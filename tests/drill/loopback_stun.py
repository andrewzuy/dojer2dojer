#!/usr/bin/env python3
"""Loopback STUN responder for local drills.

Answers any Binding Request with an XOR-MAPPED-ADDRESS that reflects the
request's *source* address — so for a process on this host, its "public"
address is 127.0.0.1:<its own UDP port>. Punches and QUIC toward that
address work over loopback, letting the whole pipeline (STUN -> announce
-> punch -> QUIC -> tunnel) be drilled without a network.

Run: python3 tests/drill/loopback_stun.py [port]
"""
import socket
import struct
import sys

MAGIC = 0x2112A442
PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 19303


def xor_mapped_v4(ip: str, port: int) -> bytes:
    """XOR-MAPPED-ADDRESS attribute value (RFC 5389 s15.2)."""
    ip_i = struct.unpack(">I", socket.inet_aton(ip))[0] ^ MAGIC
    port_x = port ^ (MAGIC >> 16)
    return struct.pack(">BBHI", 0x00, 0x01, port_x, ip_i)


s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind(("127.0.0.1", PORT))
print(f"loopback stun listening on 127.0.0.1:{PORT}", flush=True)

while True:
    data, addr = s.recvfrom(512)
    # Binding Request: type(2) len(2) cookie(4) txn(12)
    if len(data) < 20 or struct.unpack(">H", data[0:2])[0] != 0x0001:
        continue
    txn = data[8:20]
    value = xor_mapped_v4(addr[0], addr[1])
    # Attribute: type(2) XOR-MAPPED-ADDRESS + length(2) + value.
    attr = struct.pack(">HH", 0x0020, len(value)) + value
    resp = struct.pack(">HHI", 0x0101, len(attr), MAGIC) + txn + attr
    s.sendto(resp, addr)
    print(f"STUN reflected {addr[0]}:{addr[1]}", flush=True)