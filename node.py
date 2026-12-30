"""One node. Start from this file or replace it: any language is fine, only the HTTP API counts."""
import json
import os
import threading
import time
import urllib.error
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]
PEERS = [p.strip() for p in os.environ["PEERS"].split(",") if p.strip()]

LOCK = threading.Lock()
LAMPORT = 0
LOG = []
SEEN_IDS = set()
PENDING_OUTBOX = []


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


def _outbox_worker():
    while True:
        with LOCK:
            batch = list(PENDING_OUTBOX)

        progressed = False
        for item in batch:
            peer = item["peer"]
            payload = item["payload"]
            try:
                status = _post_json(f"http://{peer}/internal/chat", payload, timeout=0.5)
                if 200 <= status < 300:
                    with LOCK:
                        if item in PENDING_OUTBOX:
                            PENDING_OUTBOX.remove(item)
                    progressed = True
            except Exception:
                pass

        if not progressed:
            time.sleep(0.15)


def _enqueue_peers(message_obj, msg_id):
    payload = {
        "msg_id": msg_id,
        "message": message_obj,
    }
    with LOCK:
        for peer in PEERS:
            PENDING_OUTBOX.append({"peer": peer, "payload": payload})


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
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            with LOCK:
                messages = [
                    {
                        "text": m["text"],
                        "from": m["from"],
                        "lamport": m["lamport"],
                    }
                    for m in LOG
                ]
            return self.reply(200, {"messages": messages})
        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        global LAMPORT
        if self.path == "/say":
            payload = self.body()
            text = payload.get("text", "")
            msg_id = str(uuid.uuid4())
            with LOCK:
                LAMPORT += 1
                msg = {
                    "text": text,
                    "from": NODE_ID,
                    "lamport": LAMPORT,
                }
                LOG.append(msg)
            _enqueue_peers(msg, msg_id)
            return self.reply(200, {"status": "ok", "lamport": msg["lamport"]})

        if self.path == "/internal/chat":
            payload = self.body()
            msg_id = payload.get("msg_id")
            msg = payload.get("message")
            if not msg_id or not isinstance(msg, dict):
                return self.reply(400, {"error": "invalid payload"})

            with LOCK:
                if msg_id in SEEN_IDS:
                    return self.reply(200, {"status": "duplicate"})
                SEEN_IDS.add(msg_id)
                recv_lamport = int(msg.get("lamport", 0))
                LAMPORT = max(LAMPORT, recv_lamport) + 1
                LOG.append({
                    "text": msg.get("text", ""),
                    "from": msg.get("from", ""),
                    "lamport": recv_lamport,
                })
            return self.reply(200, {"status": "ok"})

        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


threading.Thread(target=_outbox_worker, daemon=True).start()
ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
