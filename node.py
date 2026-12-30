"""One node. Start from this file or replace it: any language is fine, only the HTTP API counts."""
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import threading
import urllib
import uuid
import urllib.request
import time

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
        self.reply(404, {"error": "not implemented"})       # TODO: /log (Part 1), /kv/<key> (Part 4)

    
    def do_POST(self):
        global lamport_clock

        data = self.body()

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
                if data["id"] in seen_messages:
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

        return self.reply(404, {"error": "not implemented"})


    def do_PUT(self):
        self.reply(404, {"error": "not implemented"})       # TODO: /kv/<key> (Part 4)

    def log_message(self, *args):
        pass
    
    
def retry_messages():
        while True:
            with lock:
                pending = list(pending_messages)

            for message in pending:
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

            time.sleep(0.5)
    
threading.Thread(
    target=retry_messages,
    daemon=True
).start()

ThreadingHTTPServer(
    ("0.0.0.0", 8000),
    Handler
).serve_forever()

ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
