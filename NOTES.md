# Notes

**Team:** Isaev Asylzhan

**How to run my image:**

The Docker image is published on GitHub Container Registry:

```bash
docker pull ghcr.io/copitancat/cdc-lab2:1b9e7a36bd65002e241816923f6c374846695355
```

The image is tagged with the full commit SHA to make each published version identifiable and reproducible.

**One design decision and why:**

We use vector clocks to track causal relationships between messages. Unlike a single Lamport clock, vector clocks allow nodes to determine whether one event causally precedes another or whether two events are concurrent. This is important when messages arrive in different orders because of network delays or partitions.

**One bug I had, how I found it, and a link to the commit that fixed it:**

I had a bug in causal message delivery. A node was forwarding messages received from another node, which allowed a message to reach a third node through an indirect path even when the original sender was disconnected from it. This violated the expected behavior during a network partition.

I found the problem by running the causal-order test. I checked the message delivery and retry logic and changed it so that nodes retry only messages they originally created. The causal-order test then verifies that messages are delivered in the correct order.

repo: https://github.com/CopitanCat/cdc-lab2
