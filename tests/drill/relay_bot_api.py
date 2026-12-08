#!/usr/bin/env python3
"""Relay-style mock Bot API for the two-process drill.

Unlike `tests/telegram/mock_bot_api.py` (a single-peer fixture with a
preconfigured queue), this is a real *relay*: several bots share one
server. A `sendMessage` from bot X to bot Y lands in Y's update stream;
each bot's `getUpdates` drains its own stream with real offset semantics
and a short hold when empty (like Telegram's long-poll).

Bots are identified by token: the part before `:` is the bot name;
`botA` -> 1001, `botB` -> 1002, anything else gets a stable 2000-range id.

Every relayed line is logged as
    RELAY <sender_id> -> <chat_id>: <text!r>
so the drill can assert on handshakes and presence heartbeats.

Run: python3 tests/drill/relay_bot_api.py <port>
"""
import http.server
import json
import sys
import threading
import time
import urllib.parse
import zlib

PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 8932

KNOWN_IDS = {"botA": 1001, "botB": 1002}


def bot_id(token: str) -> int:
    name = token.split(":", 1)[0]
    if name in KNOWN_IDS:
        return KNOWN_IDS[name]
    return 2000 + zlib.crc32(name.encode()) % 100_000


class BotState:
    def __init__(self):
        self.lock = threading.Lock()
        self.updates = []  # full list; getUpdates filters by update_id >= offset
        self.next_uid = 1


BOTS = {}  # bot_id -> BotState


def bot_state(bot_id_: int) -> BotState:
    with state_lock:
        return BOTS.setdefault(bot_id_, BotState())


state_lock = threading.Lock()


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _token(self):
        # Path looks like /bot<token>/<method>; the token itself contains ':'.
        return urllib.parse.unquote(self.path.split("/bot", 1)[1].rsplit("/", 1)[0])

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

        token = self._token()
        sender = bot_id(token)
        method = self.path.rsplit("/", 1)[1]

        if method == "getMe":
            self._send(
                {"ok": True, "result": {"id": sender, "is_bot": True, "username": token}}
            )
        elif method == "sendMessage":
            try:
                chat = int(fields.get("chat_id", "0"))
            except ValueError:
                chat = 0
            text = fields.get("text", "")
            st = bot_state(chat)
            with st.lock:
                uid = st.next_uid
                st.next_uid += 1
                st.updates.append(
                    {
                        "update_id": uid,
                        "message": {
                            "message_id": uid,
                            "from": {"id": sender, "is_bot": True, "username": token},
                            "chat": {"id": chat, "type": "private"},
                            "date": int(time.time()),
                            "text": text,
                        },
                    }
                )
            print(f"RELAY {sender} -> {chat}: {text!r}", flush=True)
            self._send({"ok": True, "result": {"message_id": uid}})
        elif method == "getUpdates":
            offset = int(fields.get("offset", "0") or 0)
            st = bot_state(sender)
            # Hold briefly when empty — like Telegram's long-poll — so the
            # watcher is not a busy loop during the drill.
            deadline = time.time() + 2.0
            while True:
                with st.lock:
                    visible = [u for u in st.updates if u["update_id"] >= offset]
                if visible or time.time() >= deadline:
                    break
                time.sleep(0.05)
            print(f"getUpdates bot={sender} offset={offset} -> {len(visible)} upd", flush=True)
            self._send({"ok": True, "result": visible})
        else:
            self._send({"ok": False, "description": f"unknown method {method}"})


if __name__ == "__main__":
    print(f"relay bot api listening on 127.0.0.1:{PORT} "
          f"(botA=1001, botB=1002)", flush=True)
    http.server.ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()