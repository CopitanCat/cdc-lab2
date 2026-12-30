"""One node. Start from this file or replace it: any language is fine, only the HTTP API counts."""
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import threading
import urllib
import uuid
import urllib.request
import time
import urllib.parse

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = os.environ["PEERS"].split(",")          # e.g. ["node-b:8000", "node-c:8000"]

lamport_clock = 0
vector_clock = {
    NODE_ID: 0,
    **{peer.split(":")[0]: 0 for peer in PEERS}
}

messages = []
seen_messages = set()
pending_messages = []
waiting_messages = []

store = {}
pending_store_updates = []

balance = 1000

snapshots = {}
received_transfers = set()

outgoing_events = []

lock = threading.Lock()



class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if (self.path == "/log"):
            with lock:
                result = list(messages)
            return self.reply(200, {"messages" : result})
    
        if self.path.startswith("/kv/"):
            key = urllib.parse.unquote(self.path[4:])# TODO: /log (Part 1), /kv/<key> (Part 4)

            with lock:
                versions = list(store.get(key, []))

            return self.reply(200, {"versions": versions})
        
        
        if self.path == "/balance":
            with lock:
                return self.reply(200, {"balance": balance})

        if self.path.startswith("/snapshot/"):
            sid = self.path[len("/snapshot/"):]

            with lock:
                snapshot = snapshots.get(sid)

                if snapshot is None:
                    return self.reply(404, {"error": "unknown snapshot"})

                return self.reply(200, {
                    "done": snapshot["done"],
                    "balance": snapshot["balance"],
                    "in_flight": snapshot["in_flight"]
                })
        
        return self.reply(404, {"error": "not implemented"})   

    
    def do_POST(self):
        global lamport_clock

        data = self.body()
        
        global balance

        if self.path == "/transfer":
            target = data["to"]
            amount = data["amount"]

            peer = next(
                (p for p in PEERS if p.split(":")[0] == target),
                None
            )

            if peer is None or amount <= 0:
                return self.reply(400, {"error": "invalid transfer"})

            with lock:
                if balance < amount:
                    return self.reply(400, {"error": "insufficient balance"})

                balance -= amount

                outgoing_events.append({
                    "path": "/transfer-receive",
                    "body": {
                        "id": str(uuid.uuid4()),
                        "from": NODE_ID,
                        "amount": amount
                    },
                    "pending": [peer]
                })

            return self.reply(200, {"ok": True})

        if self.path == "/say":
            with lock:
                lamport_clock += 1
                vector_clock[NODE_ID] += 1

                seen = {}

                for m in messages:
                    sender = m["from"]
                    seen[sender] = seen.get(sender, 0) + 1
    
                message = {
                    "id": str(uuid.uuid4()),
                    "text": data["text"],
                    "from": NODE_ID,
                    "lamport": lamport_clock,
                    "vc": vector_clock.copy(),
                    "seen": seen
                }

                seen_messages.add(message["id"])
                pending_messages.append(message)

                messages.append({
                    "text": message["text"],
                    "from": message["from"],
                    "lamport": message["lamport"],
                    "vc": message["vc"].copy(),
                    "seen" : message["seen"].copy()
                })

            return self.reply(200, {"ok": True})

        if self.path == "/receive":
            with lock:
                if data["id"] in seen_messages or any(
                    m["id"] == data["id"] for m in waiting_messages
                ):
                    return self.reply(200, {"ok": True})
                
                ready = True
                                                
                for node, count in data["seen"].items():
                    recived = sum(1 for m in messages if m["from"] == node)
                    if recived < count:
                        ready = False
                        break
                if not ready:
                    waiting_messages.append(data)
                    return self.reply(200, {"ok": True})
                
                seen_messages.add(data["id"])

                lamport_clock = max(lamport_clock, data["lamport"]) + 1

                
                for node, value in data["vc"].items():
                    vector_clock[node] = max(
                        vector_clock.get(node, 0),
                        value
                    )

                vector_clock[NODE_ID] += 1

                messages.append({
                    "text": data["text"],
                    "from": data["from"],
                    "lamport": data["lamport"],
                    "vc": data["vc"].copy(),
                    "seen": data["seen"].copy()
                })
                
                changed = True

                while changed:
                    changed = False

                    for pending in waiting_messages[:]:
                        ready = True

                        for node, count in pending["seen"].items():
                            received = sum(
                                1 for m in messages if m["from"] == node
                            )

                            if received < count:
                                ready = False
                                break

                        if ready:
                            waiting_messages.remove(pending)
                            seen_messages.add(pending["id"])

                            lamport_clock = max(
                                lamport_clock,
                                pending["lamport"]
                            ) + 1

                            for node, value in pending["vc"].items():
                                vector_clock[node] = max(
                                    vector_clock.get(node, 0),
                                    value
                                )

                            vector_clock[NODE_ID] += 1

                            messages.append({
                                "text": pending["text"],
                                "from": pending["from"],
                                "lamport": pending["lamport"],
                                "vc": pending["vc"].copy(),
                                "seen": pending["seen"].copy()
                            })

                            changed = True
                                

            return self.reply(200, {"ok": True})

        if self.path.startswith("/kv-replicate/"):
            key = urllib.parse.unquote(self.path[len("/kv-replicate/"):])
            version = data["version"]

            with lock:
                current = store.get(key, [])
                result = []

                dominated = False
                duplicate = False

                for old in current:
                    old_before_new = all(
                        old["vc"].get(node, 0) <= version["vc"].get(node, 0)
                        for node in old["vc"].keys() | version["vc"].keys()
                    )

                    new_before_old = all(
                        version["vc"].get(node, 0) <= old["vc"].get(node, 0)
                        for node in old["vc"].keys() | version["vc"].keys()
                    )

                    # Same version: already received
                    if old_before_new and new_before_old:
                        duplicate = True
                        result.append(old)

                    # Old version is obsolete
                    elif old_before_new:
                        continue

                    # Incoming version is obsolete
                    elif new_before_old:
                        dominated = True
                        result.append(old)

                    # Concurrent versions: keep both
                    else:
                        result.append(old)

                added = False

                if not duplicate and not dominated:
                    result.append(version)
                    added = True

                store[key] = result

                # Forward only genuinely new versions
                if added:
                    pending_store_updates.append({
                        "key": key,
                        "version": version
                    })

            return self.reply(200, {"ok": True})
        
        if self.path == "/transfer-receive":
            with lock:
                transfer_id = data["id"]

                if transfer_id not in received_transfers:
                    received_transfers.add(transfer_id)

                    balance += data["amount"]
                    sender = data["from"]

                    for snapshot in snapshots.values():
                        if sender in snapshot["recording"]:
                            snapshot["in_flight"][sender].append(data["amount"])

            return self.reply(200, {"ok": True})
        
        if self.path == "/snapshot":
            sid = str(uuid.uuid4())

            with lock:
                snapshots[sid] = {
                    "balance": balance,
                    "in_flight": {
                        peer.split(":")[0]: []
                        for peer in PEERS
                    },
                    "recording": {
                        peer.split(":")[0]
                        for peer in PEERS
                    },
                    "done": False
                }

                for peer in PEERS:
                    outgoing_events.append({
                        "path": "/marker",
                        "body": {
                            "id": sid,
                            "from": NODE_ID
                        },
                        "pending": [peer]
                    })

            return self.reply(200, {"id": sid})
        
        if self.path == "/marker":
            sid = data["id"]
            sender = data["from"]

            with lock:
                if sid not in snapshots:
                    snapshots[sid] = {
                        "balance": balance,
                        "in_flight": {
                            peer.split(":")[0]: []
                            for peer in PEERS
                        },
                        "recording": {
                            peer.split(":")[0]
                            for peer in PEERS
                            if peer.split(":")[0] != sender
                        },
                        "done": False
                    }

                    for peer in PEERS:
                        outgoing_events.append({
                            "path": "/marker",
                            "body": {
                                "id": sid,
                                "from": NODE_ID
                            },
                            "pending": [peer]
                        })

                else:
                    snapshots[sid]["recording"].discard(sender)

                snapshots[sid]["done"] = (
                    len(snapshots[sid]["recording"]) == 0
                )

            return self.reply(200, {"ok": True})

        return self.reply(404, {"error": "not implemented"})


    def do_PUT(self): # TODO: /kv/<key> (Part 4)
        if not self.path.startswith("/kv/"):
            return self.reply(404, {"error": "not implemented"})

        key = urllib.parse.unquote(self.path[4:])
        data = self.body()

        with lock:
            context = data.get("context", {})

            vc = context.copy()
            vc[NODE_ID] = vc.get(NODE_ID, 0) + 1

            version = {
                "value": data["value"],
                "vc": vc
            }

            current = store.get(key, [])
            result = []

            for old in current:
                old_before_new = all(
                    old["vc"].get(node, 0) <= vc.get(node, 0)
                    for node in old["vc"].keys() | vc.keys()
                )

                new_before_old = all(
                    vc.get(node, 0) <= old["vc"].get(node, 0)
                    for node in old["vc"].keys() | vc.keys()
                )

                if new_before_old and old_before_new:
                    continue

                if not old_before_new:
                    result.append(old)

            result.append(version)
            store[key] = result

            pending_store_updates.append({
                "key": key,
                "version": version
            })

        return self.reply(200, {"ok": True})      

    def log_message(self, *args):
        pass
    
    
def retry_messages():
    while True:
        # Part 6: transfers and snapshot markers
        with lock:
            events_pending = list(outgoing_events)

        blocked = set()

        for event in events_pending:
            for peer in list(event["pending"]):
                if peer in blocked:
                    continue

                try:
                    req = urllib.request.Request(
                        f"http://{peer}{event['path']}",
                        data=json.dumps(event["body"]).encode(),
                        headers={"Content-Type": "application/json"},
                        method="POST"
                    )
                    urllib.request.urlopen(req, timeout=0.3).close()

                    with lock:
                        if peer in event["pending"]:
                            event["pending"].remove(peer)

                        if not event["pending"] and event in outgoing_events:
                            outgoing_events.remove(event)

                except Exception:
                    blocked.add(peer)

        # Part 1–3: messages
        with lock:
            messages_to_send = list(pending_messages)

        for message in messages_to_send:
            for peer in PEERS:
                try:
                    req = urllib.request.Request(
                        f"http://{peer}/receive",
                        data=json.dumps(message).encode(),
                        headers={"Content-Type": "application/json"},
                        method="POST"
                    )
                    urllib.request.urlopen(req, timeout=0.3).close()
                except Exception:
                    pass

        # Part 4: KV updates
        with lock:
            updates_to_send = list(pending_store_updates)

        for update in updates_to_send:
            key = urllib.parse.quote(update["key"], safe="")

            for peer in PEERS:
                try:
                    req = urllib.request.Request(
                        f"http://{peer}/kv-replicate/{key}",
                        data=json.dumps({"version": update["version"]}).encode(),
                        headers={"Content-Type": "application/json"},
                        method="POST"
                    )
                    urllib.request.urlopen(req, timeout=0.3).close()
                except Exception:
                    pass

        time.sleep(0.5)
    
threading.Thread(
    target=retry_messages,
    daemon=True
).start()

ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
