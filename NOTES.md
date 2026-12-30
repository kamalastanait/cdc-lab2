# Lab 2 Notes: Logical Clocks

Authors: Kamal Kalenova, Saiduova Aziza

Each node (`node-a`, `node-b`, `node-c`) runs an HTTP server on port `8000` with in-memory state protected by a lock and a FIFO background outbox worker with timeouts, retries across network partitions, and message deduplication (`msg_id` / `tx_id`).

- **Part 1 (Lamport Clock):** Increments a scalar counter on local `/say` and updates `max(local, remote) + 1` on newly received messages, returning from `/say` immediately while replicating in the background.
- **Part 2 (Vector Clocks):** Tracks per-node counters (`vc`), increments its own entry on send, and merges component-wise maximums plus its own increment on receive, copying dictionaries to avoid shared-reference mutation.
- **Part 3 (Causal Delivery):** Sends `seen` counts per sender node; buffers messages whose `seen` prerequisites are not yet met in the local delivered log and drains the pending queue whenever new messages are delivered.
- **Part 4 (Replicated KV):** Stores non-dominated versions per key (`value` + `vc`), increments the local node counter from `context` on `PUT`, keeps concurrent versions until merged, and responds quickly even when isolated.
- **Part 5 & 6 (Chaos & Snapshot):** Handles randomized partitions/reorders via thread-safe state and idempotent retries, and implements Chandy-Lamport snapshots recording local balances and in-flight transfers until markers arrive from peers.

## Part 6: Chandy-Lamport Snapshot Details
- FIFO outbox ordering ensures queued transfers are delivered before snapshot markers on the same peer link.
- Each node waits for markers from all other peers before marking a snapshot `done: True`.
- Transfers arriving from a sender before its marker are recorded in `in_flight[sender]`.
