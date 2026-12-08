#!/usr/bin/env python3
"""Tiny line-echo TCP server for the drill (the tunnel's far-end service).

Run: python3 tests/drill/echo_target.py <port>
"""
import socket
import sys

PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 12347

s = socket.socket()
s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind(("127.0.0.1", PORT))
s.listen(8)
print(f"echo target listening on 127.0.0.1:{PORT}", flush=True)

while True:
    conn, _ = s.accept()
    with conn:
        f = conn.makefile("rwb", buffering=0)
        for line in f:
            conn.sendall(line)