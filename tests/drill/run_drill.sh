#!/usr/bin/env bash
# Two-process local drill for the BitTorrent Mainline DHT exchange.
#
# Wires two real p2p-tunnel processes over loopback:
#   - a loopback STUN reflector   (tests/drill/loopback_stun.py)
#   - a local DHT testnet         (examples/dht_testnet.rs — 3 seeded nodes
#                                  on 127.0.0.1, printed as BOOTSTRAP lines)
#   - a line-echo TCP target      (tests/drill/echo_target.py)
#
# Drill phases:
#   1. bring-up:   client + server negotiate (STUN -> DHT announce -> DHT
#                  lookup -> punch -> QUIC) and the tunnel comes up;
#   2. echo #1:    a line through the client's TCP port comes back;
#   3. heartbeat:  the presence beat re-PUTs the DHT record every few seconds
#                  and the tunnel SURVIVES the duplicates;
#   4. restart:    kill the server, restart it (new ephemeral port -> new
#                  "public" address + a new DHT record), the client
#                  re-negotiates and echo #2 passes.
#
# Usage: bash tests/drill/run_drill.sh
set -u
cd "$(dirname "$0")/../.."
ROOT=$PWD

STUN_PORT=19303
ECHO_PORT=12347
CLIENT_TCP=12345
BIN=target/debug/p2p-tunnel
DHT_SECRET="drill-secret"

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
cargo build --example dht_testnet 2>&1 | tail -1

echo "== start helpers (stun, DHT testnet, echo target)"
python3 tests/drill/loopback_stun.py $STUN_PORT   > "$DRILL/stun.log"   2>&1 & PIDS+=($!)
target/debug/examples/dht_testnet 3               > "$DRILL/dht.log"    2>&1 & PIDS+=($!)
python3 tests/drill/echo_target.py    $ECHO_PORT  > "$DRILL/echo.log"   2>&1 & PIDS+=($!)
wait_stun $STUN_PORT
wait_port 127.0.0.1 $ECHO_PORT

# Wait for the three BOOTSTRAP lines the testnet prints.
deadline=$((SECONDS + 60))
while [ $SECONDS -lt $deadline ]; do
  if [ "$(grep -c '^BOOTSTRAP ' "$DRILL/dht.log" 2>/dev/null)" -ge 3 ]; then break; fi
  sleep 0.5
done
if [ "$(grep -c '^BOOTSTRAP ' "$DRILL/dht.log" 2>/dev/null)" -lt 3 ]; then
  echo "FAIL: the DHT testnet never printed its bootstrap nodes"; cat "$DRILL/dht.log"; exit 1
fi
BOOTSTRAP=$(grep '^BOOTSTRAP ' "$DRILL/dht.log" | awk '{printf "\"%s\", ", $2}' | sed 's/, $//')
echo "DHT testnet bootstrap nodes: $BOOTSTRAP"

cat > "$DRILL/server.toml" <<EOF
stun_servers = ["127.0.0.1:$STUN_PORT"]
punch_interval_ms = 200
punch_timeout_secs = 10
keep_alive_interval_secs = 5
remote_target_addr = "127.0.0.1:$ECHO_PORT"

[dht]
secret = "$DHT_SECRET"
timeout_secs = 60
announce_interval_secs = 5
bootstrap_nodes = [$BOOTSTRAP]
EOF

cat > "$DRILL/client.toml" <<EOF
stun_servers = ["127.0.0.1:$STUN_PORT"]
punch_interval_ms = 200
punch_timeout_secs = 10
keep_alive_interval_secs = 5
local_tcp_listen_port = $CLIENT_TCP

[dht]
secret = "$DHT_SECRET"
timeout_secs = 60
announce_interval_secs = 5
bootstrap_nodes = [$BOOTSTRAP]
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

echo "== phase 1: bring-up (both sides exchange over the DHT)"
start_server
start_client
wait_log "$DRILL/server.log" "tunnel is up" 120
wait_log "$DRILL/client.log" "tunnel is up" 30
grep -E "announced our address on the DHT|peer address found on the DHT|bootstrapped" "$DRILL/server.log" "$DRILL/client.log" | head -8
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
BEATS_BEFORE=$(grep -c "heartbeat re-announced" "$DRILL/client.log" "$DRILL/server.log" | awk -F: '{s+=$2} END {print s+0}')
sleep 13
BEATS_AFTER=$(grep -c "heartbeat re-announced" "$DRILL/client.log" "$DRILL/server.log" | awk -F: '{s+=$2} END {print s+0}')
NEW_BEATS=$((BEATS_AFTER - BEATS_BEFORE))
if [ "$NEW_BEATS" -ge 2 ]; then
  echo "PASS 3a: $NEW_BEATS heartbeat re-PUTs in 13s"
else
  echo "FAIL 3a: only $NEW_BEATS heartbeats in 13s (expected >= 2)"; exit 1
fi
# The tunnel must NOT have been killed by the heartbeat re-PUTs.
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
: > "$DRILL/server.log"   # fresh log for the new run
start_server
# The client log already contains "tunnel is up" from phase 1 — wait for a
# SECOND occurrence instead.
deadline=$((SECONDS + 180))
while [ $SECONDS -lt $deadline ]; do
  if [ "$(grep -c 'tunnel is up' "$DRILL/client.log")" -ge 2 ]; then break; fi
  sleep 0.5
done
if [ "$(grep -c 'tunnel is up' "$DRILL/client.log")" -ge 2 ]; then
  echo "PASS 4a: client re-established after the peer restart"
else
  echo "FAIL 4a: client never re-established"; tail -30 "$DRILL/client.log"
  # Keep the processes alive for inspection (stack dumps, /proc, …) —
  # DRILL_HOLD_SECS seconds instead of the usual immediate cleanup.
  hold_secs=${DRILL_HOLD_SECS:-0}
  if [ "$hold_secs" -gt 0 ]; then
    echo "holding all drill processes for ${hold_secs}s for debugging (pids: ${PIDS[*]:-})"
    sleep "$hold_secs"
  fi
  exit 1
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

echo "== evidence: DHT / re-negotiation lines from the client"
grep -E "announced our address|peer address found|re-announc|hole punched|tunnel is up" "$DRILL/client.log" | tail -12

echo
echo "DRILL PASSED — artifacts in $DRILL"