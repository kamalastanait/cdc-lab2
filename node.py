"""Distributed chat, causal delivery, replicated KV, and Chandy-Lamport snapshot node."""
import copy
import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = [p.strip() for p in os.environ.get("PEERS", "").split(",") if p.strip()]
ALL_NODES = sorted(set([NODE_ID] + PEERS_NODES if (PEERS_NODES := [p.split(":")[0] for p in PEERS]) else [NODE_ID]))

LOCK = threading.Lock()

# Part 1-3: Chat & clocks
LAMPORT = 0
VC = {n: 0 for n in ALL_NODES}
LOG = []  # delivered messages in order
SEEN_COUNTS = {n: 0 for n in ALL_NODES}  # delivered chat messages count per sender
PENDING_CAUSAL = []  # buffered messages waiting on `seen`
PROCESSED_MSG_IDS = set()

# Part 4: Replicated KV store (per-key list of {"value": ..., "vc": {...}})
KV_STORE = {}

# Part 6: Chandy-Lamport snapshot & bank balance
BALANCE = 1000
SNAPSHOTS = {}  # snap_id -> {"done": bool, "balance": int, "in_flight": {peer_node: [amounts]}, "recorded_peers": set()}

# Background outbox queue of dicts: {"peer": "host:port", "path": "/internal/...", "payload": {...}}
OUTBOX = []


def _vc_leq(a, b):
    keys = set(a.keys()) | set(b.keys())
    return all(int(a.get(k, 0)) <= int(b.get(k, 0)) for k in keys)


def _vc_eq(a, b):
    keys = set(a.keys()) | set(b.keys())
    return all(int(a.get(k, 0)) == int(b.get(k, 0)) for k in keys)


def _vc_before(a, b):
    return _vc_leq(a, b) and not _vc_eq(a, b)


def _vc_merge_inc(local_vc, remote_vc, self_id):
    merged = {}
    keys = set(local_vc.keys()) | set(remote_vc.keys()) | {self_id}
    for k in keys:
        merged[k] = max(int(local_vc.get(k, 0)), int(remote_vc.get(k, 0)))
    merged[self_id] = merged.get(self_id, 0) + 1
    return merged


def _post_json(url, payload, timeout=0.5):
    data = json.dumps(payload).encode()
    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status


def _enqueue(path, payload, peers=None):
    targets = PEERS if peers is None else peers
    with LOCK:
        for peer in targets:
            OUTBOX.append({
                "peer": peer,
                "path": path,
                "payload": copy.deepcopy(payload),
            })


def _outbox_worker():
    while True:
        with LOCK:
            seen_peers = set()
            head_items = []
            for item in OUTBOX:
                p = item["peer"]
                if p not in seen_peers:
                    seen_peers.add(p)
                    head_items.append(item)

        progressed = False
        for item in head_items:
            peer = item["peer"]
            path = item["path"]
            payload = item["payload"]
            try:
                status = _post_json(f"http://{peer}{path}", payload, timeout=0.8)
                if 200 <= status < 300:
                    with LOCK:
                        if item in OUTBOX:
                            OUTBOX.remove(item)
                    progressed = True
            except Exception:
                pass

        if not progressed:
            time.sleep(0.08)


def _can_deliver_causal(msg_seen):
    for node, req_cnt in msg_seen.items():
        if SEEN_COUNTS.get(node, 0) < int(req_cnt):
            return False
    return True


def _deliver_chat_locked(msg):
    global LAMPORT, VC
    sender = msg.get("from", "")
    recv_lamport = int(msg.get("lamport", 0))
    recv_vc = msg.get("vc") or {}

    LAMPORT = max(LAMPORT, recv_lamport) + 1
    VC = _vc_merge_inc(VC, recv_vc, NODE_ID)

    if sender:
        SEEN_COUNTS[sender] = SEEN_COUNTS.get(sender, 0) + 1

    entry = {
        "text": msg.get("text", ""),
        "from": sender,
        "lamport": recv_lamport,
        "vc": copy.deepcopy(recv_vc),
    }
    LOG.append(entry)


def _drain_pending_locked():
    changed = True
    while changed:
        changed = False
        remaining = []
        for item in PENDING_CAUSAL:
            if _can_deliver_causal(item.get("seen") or {}):
                _deliver_chat_locked(item)
                changed = True
            else:
                remaining.append(item)
        PENDING_CAUSAL[:] = remaining


def _add_kv_version_locked(key, new_ver):
    versions = KV_STORE.setdefault(key, [])
    new_vc = new_ver.get("vc") or {}

    # If an existing version strictly dominates or equals new_ver, drop new_ver
    for existing in versions:
        evc = existing.get("vc") or {}
        if _vc_eq(evc, new_vc) or _vc_before(new_vc, evc):
            return

    # Remove existing versions dominated by new_ver
    kept = []
    for existing in versions:
        evc = existing.get("vc") or {}
        if not _vc_before(evc, new_vc):
            kept.append(existing)

    kept.append({"value": new_ver.get("value"), "vc": copy.deepcopy(new_vc)})
    KV_STORE[key] = kept


def _expected_marker_senders():
    peer_names = [p.split(":")[0] for p in PEERS if p.split(":")[0] != NODE_ID]
    if peer_names:
        return set(peer_names)
    return {n for n in ALL_NODES if n != NODE_ID}


def _start_snapshot_locked(snap_id):
    if snap_id in SNAPSHOTS:
        return
    expected = _expected_marker_senders()
    SNAPSHOTS[snap_id] = {
        "done": len(expected) == 0,
        "balance": BALANCE,
        "in_flight": {pn: [] for pn in sorted(expected)},
        "recorded_peers": set(),
    }
    for peer in PEERS:
        OUTBOX.append({
            "peer": peer,
            "path": "/internal/marker",
            "payload": {"snap_id": snap_id, "from": NODE_ID},
        })


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        length = int(self.headers.get("Content-Length", 0))
        if length <= 0:
            return {}
        return json.loads(self.rfile.read(length).decode() or "{}")

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path

        if path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if path == "/log":
            with LOCK:
                msgs = [
                    {
                        "text": m["text"],
                        "from": m["from"],
                        "lamport": m["lamport"],
                        "vc": copy.deepcopy(m["vc"]),
                    }
                    for m in LOG
                ]
            return self.reply(200, {"messages": msgs})

        if path.startswith("/kv/"):
            key = urllib.parse.unquote(path[4:])
            with LOCK:
                vers = [
                    {"value": v["value"], "vc": copy.deepcopy(v["vc"])}
                    for v in KV_STORE.get(key, [])
                ]
            return self.reply(200, {"versions": vers})

        if path == "/balance":
            with LOCK:
                return self.reply(200, {"balance": BALANCE})

        if path.startswith("/snapshot/"):
            snap_id = urllib.parse.unquote(path[10:])
            with LOCK:
                snap = SNAPSHOTS.get(snap_id)
                if not snap or not snap["done"]:
                    return self.reply(404, {"error": "snapshot not ready"})
                return self.reply(200, {
                    "done": True,
                    "balance": snap["balance"],
                    "in_flight": copy.deepcopy(snap["in_flight"]),
                })

        self.reply(404, {"error": "not found"})

    def do_POST(self):
        global LAMPORT, VC, BALANCE
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path

        if path == "/say":
            payload = self.body()
            text = payload.get("text", "")
            msg_id = str(uuid.uuid4())
            with LOCK:
                LAMPORT += 1
                VC[NODE_ID] = VC.get(NODE_ID, 0) + 1
                msg_vc = copy.deepcopy(VC)
                msg_seen = copy.deepcopy(SEEN_COUNTS)
                SEEN_COUNTS[NODE_ID] = SEEN_COUNTS.get(NODE_ID, 0) + 1

                entry = {
                    "text": text,
                    "from": NODE_ID,
                    "lamport": LAMPORT,
                    "vc": msg_vc,
                }
                LOG.append(entry)

                wire_msg = {
                    "msg_id": msg_id,
                    "text": text,
                    "from": NODE_ID,
                    "lamport": LAMPORT,
                    "vc": msg_vc,
                    "seen": msg_seen,
                }
                for peer in PEERS:
                    OUTBOX.append({
                        "peer": peer,
                        "path": "/internal/chat",
                        "payload": copy.deepcopy(wire_msg),
                    })
            return self.reply(200, {"status": "ok", "lamport": entry["lamport"], "vc": entry["vc"]})

        if path == "/internal/chat":
            payload = self.body()
            msg_id = payload.get("msg_id")
            if not msg_id:
                return self.reply(400, {"error": "missing msg_id"})
            with LOCK:
                if msg_id in PROCESSED_MSG_IDS:
                    return self.reply(200, {"status": "duplicate"})
                PROCESSED_MSG_IDS.add(msg_id)
                if _can_deliver_causal(payload.get("seen") or {}):
                    _deliver_chat_locked(payload)
                    _drain_pending_locked()
                else:
                    PENDING_CAUSAL.append(copy.deepcopy(payload))
            return self.reply(200, {"status": "ok"})

        if path == "/internal/kv":
            payload = self.body()
            msg_id = payload.get("msg_id")
            key = payload.get("key")
            ver = payload.get("version")
            if not msg_id or key is None or not isinstance(ver, dict):
                return self.reply(400, {"error": "invalid kv payload"})
            with LOCK:
                if msg_id in PROCESSED_MSG_IDS:
                    return self.reply(200, {"status": "duplicate"})
                PROCESSED_MSG_IDS.add(msg_id)
                _add_kv_version_locked(key, ver)
            return self.reply(200, {"status": "ok"})

        if path == "/transfer":
            payload = self.body()
            to_node = payload.get("to")
            amount = int(payload.get("amount", 0))
            tx_id = str(uuid.uuid4())
            with LOCK:
                BALANCE -= amount
                target_peers = [p for p in PEERS if p.split(":")[0] == to_node] or PEERS
                for peer in target_peers:
                    OUTBOX.append({
                        "peer": peer,
                        "path": "/internal/transfer",
                        "payload": {"tx_id": tx_id, "from": NODE_ID, "to": to_node, "amount": amount},
                    })
            return self.reply(200, {"status": "ok"})

        if path == "/internal/transfer":
            payload = self.body()
            tx_id = payload.get("tx_id")
            sender = payload.get("from", "")
            amount = int(payload.get("amount", 0))
            with LOCK:
                if tx_id and tx_id in PROCESSED_MSG_IDS:
                    return self.reply(200, {"status": "duplicate"})
                if tx_id:
                    PROCESSED_MSG_IDS.add(tx_id)
                BALANCE += amount
                for snap in SNAPSHOTS.values():
                    if sender not in snap["recorded_peers"]:
                        snap["in_flight"].setdefault(sender, []).append(amount)
            return self.reply(200, {"status": "ok"})

        if path == "/snapshot" or path.startswith("/snapshot/"):
            payload = self.body()
            snap_id = (
                payload.get("id")
                if path == "/snapshot"
                else urllib.parse.unquote(path[10:])
            ) or str(uuid.uuid4())
            with LOCK:
                _start_snapshot_locked(snap_id)
            return self.reply(200, {"status": "started", "id": snap_id})

        if path == "/internal/marker":
            payload = self.body()
            snap_id = payload.get("snap_id")
            sender = payload.get("from", "")
            with LOCK:
                if snap_id not in SNAPSHOTS:
                    _start_snapshot_locked(snap_id)
                snap = SNAPSHOTS[snap_id]
                if sender:
                    snap["recorded_peers"].add(sender)
                    snap["in_flight"].setdefault(sender, [])
                expected = _expected_marker_senders()
                if expected.issubset(snap["recorded_peers"]):
                    snap["done"] = True
            return self.reply(200, {"status": "ok"})

        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        if path.startswith("/kv/"):
            key = urllib.parse.unquote(path[4:])
            payload = self.body()
            value = payload.get("value")
            context = payload.get("context") or {}
            msg_id = str(uuid.uuid4())
            with LOCK:
                new_vc = {k: int(v) for k, v in context.items()}
                new_vc[NODE_ID] = int(new_vc.get(NODE_ID, 0)) + 1
                ver = {"value": value, "vc": new_vc}
                _add_kv_version_locked(key, ver)
                for peer in PEERS:
                    OUTBOX.append({
                        "peer": peer,
                        "path": "/internal/kv",
                        "payload": {"msg_id": msg_id, "key": key, "version": copy.deepcopy(ver)},
                    })
            return self.reply(200, {"status": "ok", "vc": new_vc})

        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


threading.Thread(target=_outbox_worker, daemon=True).start()
ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
