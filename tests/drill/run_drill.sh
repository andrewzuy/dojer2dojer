#!/usr/bin/env bash
# Two-process local drill for the Telegram "private DHT" layer.
#
# Wires two real p2p-tunnel processes over loopback:
#   - a loopback STUN reflector   (tests/drill/loopback_stun.py)
#   - a relay mock Bot API        (tests/drill/relay_bot_api.py — botA <-> botB)
#   - a line-echo TCP target      (tests/drill/echo_target.py)
#
# Drill phases:
#   1. bring-up:   client + server negotiate (READY handshake -> STUN ->
#                  announce -> punch -> QUIC) and the tunnel comes up;
#   2. echo #1:    a line through the client's TCP port comes back;
#   3. heartbeat:  the presence beat re-announces PTUN v1 every few seconds
#                  and the tunnel SURVIVES the duplicates (regression: it
#                  used to re-negotiate on every PeerAddress event);
#   4. restart:    kill the server, restart it (new ephemeral port -> new
#                  "public" address), the client re-negotiates and echo #2
#                  passes — the peer-address-change path.
#
# Usage: bash tests/drill/run_drill.sh
set -u
cd "$(dirname "$0")/../.."
ROOT=$PWD

STUN_PORT=19303
RELAY_PORT=8932
ECHO_PORT=12347
CLIENT_TCP=12345
BIN=target/debug/p2p-tunnel
export PTUN_TELEGRAM_API_BASE="http://127.0.0.1:$RELAY_PORT"

DRILL=$(mktemp -d /tmp/p2p-drill.XXXXXX)
PIDS=()

cleanup() {
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] && kill "$pid" 2>/dev/null
  done
  wait 2>/dev/null
  echo "--- drill artifacts in $DRILL (kept for inspection)"
}
trap cleanup EXIT

wait_port() { # host port [attempts] — TCP readiness
  local host=$1 port=$2 n=${3:-100}
  for _ in $(seq "$n"); do
    if python3 -c "import socket,sys; socket.create_connection(('$host',$port),0.2).close()" 2>/dev/null; then
      return 0
    fi
    sleep 0.1
  done
  echo "FAIL: $host:$port never came up"; exit 1
}

wait_stun() { # port — send a real Binding Request, expect a reply
  local port=$1 n=100
  for _ in $(seq "$n"); do
    if python3 - "$port" <<'EOF' 2>/dev/null
import socket, struct, sys
port = int(sys.argv[1])
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.settimeout(0.3)
s.sendto(struct.pack(">HHI", 1, 0, 0x2112A442) + bytes(12), ("127.0.0.1", port))
data, _ = s.recvfrom(512)
assert struct.unpack(">H", data[0:2])[0] == 0x0101
EOF
    then
      return 0
    fi
    sleep 0.1
  done
  echo "FAIL: STUN on 127.0.0.1:$port never answered"; exit 1
}

wait_log() { # file pattern timeout_s — wait for the pattern to appear
  local file=$1 pat=$2 t=${3:-90}
  local deadline=$((SECONDS + t))
  while [ $SECONDS -lt $deadline ]; do
    if grep -q "$pat" "$file" 2>/dev/null; then return 0; fi
    sleep 0.5
  done
  echo "FAIL: timeout waiting for /$pat/ in $file"; tail -20 "$file"; exit 1
}

echo "== build"
cargo build 2>&1 | tail -1

echo "== start helpers (stun, relay, echo target)"
python3 tests/drill/loopback_stun.py $STUN_PORT   > "$DRILL/stun.log"   2>&1 & PIDS+=($!)
python3 tests/drill/relay_bot_api.py  $RELAY_PORT > "$DRILL/relay.log"  2>&1 & PIDS+=($!)
python3 tests/drill/echo_target.py    $ECHO_PORT  > "$DRILL/echo.log"   2>&1 & PIDS+=($!)
wait_stun $STUN_PORT
wait_port 127.0.0.1 $RELAY_PORT
wait_port 127.0.0.1 $ECHO_PORT

cat > "$DRILL/server.toml" <<EOF
stun_servers = ["127.0.0.1:$STUN_PORT"]
punch_interval_ms = 200
punch_timeout_secs = 10
keep_alive_interval_secs = 5
remote_target_addr = "127.0.0.1:$ECHO_PORT"

[telegram]
token = "botB:tok"
peer_bot_id = 1001
secret = "drill-secret"
timeout_secs = 30
announce_interval_secs = 5
EOF

cat > "$DRILL/client.toml" <<EOF
stun_servers = ["127.0.0.1:$STUN_PORT"]
punch_interval_ms = 200
punch_timeout_secs = 10
keep_alive_interval_secs = 5
local_tcp_listen_port = $CLIENT_TCP

[telegram]
token = "botA:tok"
peer_bot_id = 1002
secret = "drill-secret"
timeout_secs = 30
announce_interval_secs = 5
EOF

start_server() {
  "$BIN" --config "$DRILL/server.toml" --role server --no-tui --verbose \
    > "$DRILL/server.log" 2>&1 &
  PIDS+=($!)
}
start_client() {
  "$BIN" --config "$DRILL/client.toml" --role client --no-tui --verbose \
    > "$DRILL/client.log" 2>&1 &
  PIDS+=($!)
}

echo "== phase 1: bring-up (both sides negotiate)"
start_server
start_client
wait_log "$DRILL/server.log" "tunnel is up" 90
wait_log "$DRILL/client.log" "tunnel is up" 30
grep -E "PTUN READY|sent PTUN ROLE|peer role declared" "$DRILL/relay.log" "$DRILL/server.log" "$DRILL/client.log" | head -6
echo "PASS 1: tunnel up on both sides"

echo "== phase 2: echo through the tunnel"
python3 - "$CLIENT_TCP" "hello-drill-1" <<'EOF'
import socket, sys
port, msg = int(sys.argv[1]), sys.argv[2]
s = socket.create_connection(("127.0.0.1", port), timeout=10)
s.sendall((msg + "\n").encode())
got = s.recv(200).decode().strip()
s.close()
assert got == msg, f"echo mismatch: {got!r} != {msg!r}"
print(f"PASS 2: echo ok ({got})")
EOF

echo "== phase 3: presence heartbeat + tunnel survival"
BEATS_BEFORE=$(grep -c "PTUN v1" "$DRILL/relay.log" || true)
sleep 13
BEATS_AFTER=$(grep -c "PTUN v1" "$DRILL/relay.log" || true)
NEW_BEATS=$((BEATS_AFTER - BEATS_BEFORE))
if [ "$NEW_BEATS" -ge 3 ]; then
  echo "PASS 3a: $NEW_BEATS heartbeat announcements relayed in 13s"
else
  echo "FAIL 3a: only $NEW_BEATS heartbeats in 13s (expected >= 3)"; exit 1
fi
# The tunnel must NOT have been killed by duplicate heartbeats.
if grep -q "peer address changed" "$DRILL/client.log" "$DRILL/server.log"; then
  echo "FAIL 3b: tunnel re-negotiated on a duplicate heartbeat"; exit 1
fi
python3 - "$CLIENT_TCP" "still-up-after-heartbeats" <<'EOF'
import socket, sys
port, msg = int(sys.argv[1]), sys.argv[2]
s = socket.create_connection(("127.0.0.1", port), timeout=10)
s.sendall((msg + "\n").encode())
got = s.recv(200).decode().strip()
s.close()
assert got == msg, f"echo mismatch: {got!r}"
print("PASS 3b: tunnel survived the heartbeats, echo ok")
EOF

echo "== phase 4: peer restart (new address) -> re-negotiation"
# Kill the server tunnel process (the one running the server config).
SRV_TUNNEL_PID=$(pgrep -f "config $DRILL/server.toml" | head -1)
kill "$SRV_TUNNEL_PID"
# The cleanup trap may kill the same (now-dead) pid again — harmless.
wait_log "$DRILL/client.log" "retrying in" 60
: > "$DRILL/server.log"   # fresh log for the new run
start_server
# The client log already contains "tunnel is up" from phase 1 — wait for a
# SECOND occurrence instead.
deadline=$((SECONDS + 120))
while [ $SECONDS -lt $deadline ]; do
  if [ "$(grep -c 'tunnel is up' "$DRILL/client.log")" -ge 2 ]; then break; fi
  sleep 0.5
done
if [ "$(grep -c 'tunnel is up' "$DRILL/client.log")" -ge 2 ]; then
  echo "PASS 4a: client re-established after the peer restart"
else
  echo "FAIL 4a: client never re-established"; tail -30 "$DRILL/client.log"; exit 1
fi
python3 - "$CLIENT_TCP" "hello-drill-2-after-restart" <<'EOF'
import socket, sys
port, msg = int(sys.argv[1]), sys.argv[2]
s = socket.create_connection(("127.0.0.1", port), timeout=10)
s.sendall((msg + "\n").encode())
got = s.recv(200).decode().strip()
s.close()
assert got == msg, f"echo mismatch: {got!r}"
print("PASS 4b: echo ok after restart")
EOF

echo "== evidence: registry / re-negotiation lines from the client"
grep -E "registry|re-sending|re-announc|peer address|hole punched|tunnel is up" "$DRILL/client.log" | tail -12

echo
echo "DRILL PASSED — artifacts in $DRILL"