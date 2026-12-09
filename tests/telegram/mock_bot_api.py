"""Mock Telegram Bot API server for smoke-testing p2p-tunnel's telegram module.

Serves the three endpoints the client uses:
  POST /bot<token>/getMe          -> ok, result {id: OWN_ID}
  POST /bot<token>/sendMessage    -> ok, result {...}  (logs the payload)
  POST /bot<token>/getUpdates     -> the preconfigured queue, filtered by
                                     the offset the client passes.

Run: python3 tests/telegram/mock_bot_api.py <port>
"""
import http.server
import json
import os
import sys
import threading
import time
import urllib.parse

NOW = int(time.time())

# Optional signal mode: when MOCK_SIGNAL is "BYE", "RENEGOTIATE" or "READY",
# every getUpdates response also carries a fresh signal line from the peer
# bot — simulating the peer going away / re-establishing / coming back.
MOCK_SIGNAL = os.environ.get("MOCK_SIGNAL", "").strip().upper()
SIGNAL_PREFIX = {
    "BYE": "PTUN BYE ",
    "RENEGOTIATE": "PTUN RENEGOTIATE ",
    "READY": "PTUN READY ",
}.get(MOCK_SIGNAL)

PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 8931
OWN_ID = 1001          # this bot's id (echo sender)
PEER_ID = 9001         # the peer bot's id
PEER_ADDR = "203.0.113.7:48000"

# Stale message already in the queue when the run starts: an announcement
# from an hour ago (a previous run of the peer). The client must reject it
# as stale by `date` — its NAT mapping is long gone — and never treat it as
# a fresh peer address. (Real Telegram messages always carry a `date`.)
STALE = [
    {"update_id": 100, "message": {
        "message_id": 1,
        "from": {"id": PEER_ID, "is_bot": True, "username": "peer_bot"},
        "chat": {"id": OWN_ID, "type": "private"},
        "date": NOW - 3600,   # an hour old: past MAX_ADDR_AGE_SECS
        "text": "PTUN v1 99.99.99.99:1",   # stale, must be ignored
    }},
]
# The peer's fresh address arrives *after* the run starts. Its update_id is
# strictly higher than every stale one (real Telegram ids are monotonic) and
# its date is current, so it is the one that must be accepted. It carries the
# v2 ordered format: epoch 77 identifies the peer's current run.
FRESH = {
    "update_id": 102, "message": {
        "message_id": 2,
        "from": {"id": PEER_ID, "is_bot": True, "username": "peer_bot"},
        "chat": {"id": OWN_ID, "type": "private"},
        "date": NOW,
        "text": f"PTUN v2 77 1 {PEER_ADDR}",
    }
}
# A *delayed* line from the peer's PREVIOUS run (epoch 76), delivered after
# the fresh one. Its Telegram date is older than FRESH's, so the registry
# gate must reject it — the peer address must never flip back to it.
DELAYED_OLD_RUN = {
    "update_id": 104, "message": {
        "message_id": 5,
        "from": {"id": PEER_ID, "is_bot": True, "username": "peer_bot"},
        "chat": {"id": OWN_ID, "type": "private"},
        "date": NOW - 30,
        "text": "PTUN v2 76 9 192.0.2.55:1",
    }
}
# Our own echoed send, which the client must ignore (loop safety).
ECHO = {
    "update_id": 103, "message": {
        "message_id": 3,
        "from": {"id": OWN_ID, "is_bot": True, "username": "own_bot"},
        "chat": {"id": PEER_ID, "type": "private"},
        "date": NOW,
        "text": "PTUN v1 198.51.100.9:4433",
    }
}

# The full, time-ordered queue: stale backlog, then (once the peer "starts
# up") the fresh peer msg + our echo + a delayed line from the peer's
# previous run. The client only sees entries whose update_id >= the offset
# it passes.
QUEUE = STALE + [FRESH, ECHO, DELAYED_OLD_RUN]

state = {"peer_started": False, "peer_ready": False, "next_ready_uid": 200}


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    @staticmethod
    def _ready_line(update_id):
        return {
            "update_id": update_id, "message": {
                "message_id": 4,
                "from": {"id": PEER_ID, "is_bot": True, "username": "peer_bot"},
                "chat": {"id": OWN_ID, "type": "private"},
                "date": int(time.time()),
                "text": "PTUN READY test-secret",
            }
        }

    def _send(self, obj):
        body = json.dumps(obj).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        form = self.rfile.read(length).decode() if length else ""
        fields = {}
        for part in form.split("&"):
            if "=" in part:
                k, v = part.split("=", 1)
                fields[urllib.parse.unquote_plus(k)] = urllib.parse.unquote_plus(v)

        path = self.path
        if path.endswith("/getMe"):
            print(f"  getMe -> id {OWN_ID}", flush=True)
            self._send({"ok": True, "result": {"id": OWN_ID, "is_bot": True, "username": "own_bot"}})
        elif path.endswith("/sendMessage"):
            print(f"  sendMessage chat_id={fields.get('chat_id')} text={fields.get('text')!r}", flush=True)
            if fields.get("chat_id") == str(PEER_ID):
                text = fields.get("text", "")
                if text.startswith("PTUN READY"):
                    # The peer confirms readiness — it answers with a fresh
                    # READY line carrying our (test) secret. Each handshake
                    # gets a fresh update_id, like a real Telegram update.
                    state["peer_ready"] = True
                    state["next_ready_uid"] += 1
                elif text.startswith("PTUN v1 ") or text.startswith("PTUN v2 "):
                    # The peer sees our address announcement and starts up,
                    # posting its own address.
                    state["peer_started"] = True
                self._send({"ok": True, "result": {"message_id": 1}})
            else:
                self._send({"ok": False, "description": "chat not found"})
        elif path.endswith("/getUpdates"):
            offset = int(fields.get("offset", "0") or 0)
            # Simulate the peer starting up after the first poll: before the
            # client has sent its own address, only the stale backlog exists.
            # Real getUpdates semantics: return updates with update_id >= offset.
            if not state["peer_started"]:
                visible = [u for u in STALE if u["update_id"] >= offset]
            else:
                visible = [u for u in QUEUE if u["update_id"] >= offset]
            if state["peer_ready"]:
                ready = self._ready_line(state["next_ready_uid"])
                if ready["update_id"] >= offset:
                    visible = visible + [ready]
            if SIGNAL_PREFIX:
                visible = visible + [{"update_id": 900, "message": {
                    "message_id": 900,
                    "from": {"id": PEER_ID, "is_bot": True, "username": "peer_bot"},
                    "chat": {"id": OWN_ID, "type": "private"},
                    "date": NOW,
                    "text": f"{SIGNAL_PREFIX}test-secret",
                }}]
            print(f"  getUpdates offset={offset} -> {len(visible)} upd", flush=True)
            self._send({"ok": True, "result": visible})
        else:
            print(f"  ??? {path}", flush=True)
            self._send({"ok": False, "description": "unknown method"})


http.server.ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()
