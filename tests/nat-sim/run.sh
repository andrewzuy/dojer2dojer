#!/usr/bin/env bash
# NAT simulation driver — Phase 12 Tier 1.
#
# Builds a two-NAT topology inside a single unprivileged user+net namespace
# (no root on the host required):
#
#   natA (10.0.0.1)  ──veth──  box (fake "internet"/two NAT gateways)  ──veth──  natB (10.1.0.1)
#   tunnel SERVER +          fake STUN (stun_server.py) +           tunnel CLIENT +
#   echo target              DNAT/SNAT rules                        probe client
#
# natA believes its public address is 172.16.0.1:<port>, natB believes it is
# 172.16.0.2:<port> — exactly as if each sat behind its own home NAT. The
# fake STUN programs the DNAT "port mapping" live when each side discovers
# its address; the box additionally SNATs forwarded traffic so each side
# sees the peer's *fake public* address (what punch() and QUIC validate).
#
# Exchange mode is MANUAL (the namespaces have no uplink, so Telegram is not
# reachable): the driver feeds each side the peer's discovered address via a
# FIFO, and re-feeds during the reconnect drill as addresses change.
#
# Usage:  tests/nat-sim/run.sh [--no-drill]
# Env:    P2P_TUNNEL_BIN  path to the binary (default: repo target/debug)
# Exit:   0 = all checks passed, non-zero = failure (with log tails printed).

set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"
BIN="${P2P_TUNNEL_BIN:-$REPO/target/debug/p2p-tunnel}"
DRILL=1
[ "${1:-}" = "--no-drill" ] && DRILL=0

if [ ! -x "$BIN" ]; then
  echo "== building $BIN =="
  (cd "$REPO" && cargo build)
fi

# Re-exec inside a user+net namespace as our own root. Everything below runs
# there; when this script exits, the namespaces (and all rules) die with it.
if [ "${NATSIM_INNER:-}" != "1" ]; then
  exec env NATSIM_INNER=1 unshare --user --map-root-user --net bash "$0" "$@"
fi

# ---------------------------------------------------------------- inner ----
set -euo pipefail
WORK="$(mktemp -d /tmp/nat-sim.XXXXXX)"
PIDS=()
FEEDER=""
FAIL=0

cleanup() {
  touch "$WORK/STOP" 2>/dev/null || true
  [ -n "$FEEDER" ] && kill "$FEEDER" 2>/dev/null || true
  # PIDS holds the subshells around `nsenter ... &`; nsenter forks the real
  # process into the child netns, so killing the wrapper orphans it and it
  # keeps running in the (then destroyed) namespace, spamming ENETUNREACH.
  # Match the exec'd processes by their unique paths instead.
  pkill -f -- "$WORK/" 2>/dev/null || true
  pkill -f -- "echo_target.py 14012" 2>/dev/null || true
  for p in "${PIDS[@]:-}"; do kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
  if [ "${NATSIM_KEEP:-}" = "1" ]; then
    echo "   (logs kept in $WORK)"
  else
    rm -rf "$WORK"
  fi
  # A failing last command in an EXIT trap overrides the script's exit status
  # under `set -e` — keep the trap's own status at zero.
  return 0
}
trap cleanup EXIT

fail() { echo "FAIL: $*"; FAIL=1; }
ok()   { echo "  ✓ $*"; }

# Strip ANSI + fetch the latest "discovered public address" from a log.
latest_public() {
  sed 's/\x1b\[[0-9;]*m//g' "$1" 2>/dev/null \
    | grep -o 'public_addr=[0-9.]*:[0-9]*' | tail -1 | cut -d= -f2 || true
}

# Wait until grep finds $2 in $1, or timeout (secs). Returns 1 on timeout.
wait_for() { # file pattern secs
  local i=0
  while [ "$i" -lt "$3" ]; do
    grep -q "$2" "$1" 2>/dev/null && return 0
    sleep 1; i=$((i+1))
  done
  return 1
}

echo "== NAT simulation (rootless netns topology) =="
echo "   workdir: $WORK"

# --- sysctls: forwarding in the box, no rp_filter anywhere ---------------
sysctl -q -w net.ipv4.ip_forward=1 net.ipv4.conf.all.rp_filter=0

# --- child namespaces (natA, natB) ----------------------------------------
unshare -n sleep infinity & local_pid=$!; NETA=$local_pid
PIDS+=("$local_pid")
unshare -n sleep infinity & local_pid=$!; NETB=$local_pid
PIDS+=("$local_pid")
sleep 0.3

inA() { nsenter -t "$NETA" -n -- "$@"; }
inB() { nsenter -t "$NETB" -n -- "$@"; }

# --- veth wiring ------------------------------------------------------------
ip link add vethA type veth peer name vethA-box
ip link add vethB type veth peer name vethB-box
ip link set vethA netns "$NETA"
ip link set vethB netns "$NETB"

ip addr add 10.0.0.254/24 dev vethA-box
ip addr add 10.1.0.254/24 dev vethB-box
ip link set vethA-box up
ip link set vethB-box up

inA sysctl -q -w net.ipv4.conf.all.rp_filter=0
inB sysctl -q -w net.ipv4.conf.all.rp_filter=0
inA ip link set lo up
inB ip link set lo up
inA ip addr add 10.0.0.1/24 dev vethA
inA ip link set vethA up
inA ip route add default via 10.0.0.254
inB ip addr add 10.1.0.1/24 dev vethB
inB ip link set vethB up
inB ip route add default via 10.1.0.254

inA ping -c1 -W2 10.0.0.254 >/dev/null && ok "natA → box reachable"
inB ping -c1 -W2 10.1.0.254 >/dev/null && ok "natB → box reachable"

# Connectivity watchdog: ping each gateway every second so a later breakage
# gets a timestamped trace instead of a mystery.
(
  while [ ! -f "$WORK/STOP" ]; do
    date +%T >> "$WORK/wd.heartbeat" 2>/dev/null || true
    inA ping -c1 -W1 10.0.0.254 >/dev/null 2>&1 || echo "$(date +%T) natA→gw FAIL" >> "$WORK/wdA.log"
    inB ping -c1 -W1 10.1.0.254 >/dev/null 2>&1 || echo "$(date +%T) natB→gw FAIL" >> "$WORK/wdB.log"
    sleep 1
  done
) &
WD=$!

# --- NAT source rewriting for forwarded traffic -----------------------------
# Without this each side would see the peer's PRIVATE address, which
# punch() (from==peer) and QUIC (remote address pinning) reject. The SNAT
# keeps the source port, so fake public = fake IP : same port.
iptables -t nat -A POSTROUTING -s 10.0.0.0/24 -d 10.1.0.0/24 -j SNAT --to-source 172.16.0.1
iptables -t nat -A POSTROUTING -s 10.1.0.0/24 -d 10.0.0.0/24 -j SNAT --to-source 172.16.0.2
ok "box SNAT rules installed"

# --- fake STUN in the box -----------------------------------------------------
python3 "$HERE/stun_server.py" > "$WORK/stun.log" 2>&1 &
STUN=$!; PIDS+=("$STUN")
for i in $(seq 1 20); do grep -q listening "$WORK/stun.log" && break; sleep 0.2; done
grep -q listening "$WORK/stun.log" || { fail "fake STUN did not start"; cat "$WORK/stun.log"; exit 1; }
ok "fake STUN listening"

# --- configs (manual exchange; namespaces have no uplink) ---------------------
cat > "$WORK/srv.toml" <<EOF
stun_servers = ["10.0.0.254:19302"]
punch_interval_ms = 200
punch_timeout_secs = 5
keep_alive_interval_secs = 5
remote_target_addr = "127.0.0.1:14012"
EOF
cat > "$WORK/cli.toml" <<EOF
stun_servers = ["10.1.0.254:19302"]
punch_interval_ms = 200
punch_timeout_secs = 5
keep_alive_interval_secs = 5
local_tcp_listen_port = 14011
EOF

# Address feeders: the manual prompt reads peer addresses from FIFOs; a
# background loop keeps pushing the freshest discovered addresses so prompt
# loops during the reconnect drill always find a (near-)current value.
mkfifo "$WORK/srv.in" "$WORK/cli.in"
exec 3<>"$WORK/srv.in"   # feed → server prompts
exec 4<>"$WORK/cli.in"   # feed → client prompts

# True when a side's most recent prompt line has no "starting hole punching"
# after it — i.e. the process is blocked on the prompt read right now. (The
# prompt and the punch-start line can share one line when the read already
# completed; equal line numbers then mean "not waiting".)
at_prompt() { # $1 = log file
  local txt lp kn
  txt="$(sed 's/\x1b\[[0-9;]*m//g' "$1" 2>/dev/null)"
  lp="$(printf '%s\n' "$txt" | grep -n "Enter peer's public address" | tail -1 | cut -d: -f1)"
  kn="$(printf '%s\n' "$txt" | grep -n "starting hole punching" | tail -1 | cut -d: -f1)"
  [ -n "$lp" ] && [ "${kn:-0}" -lt "$lp" ]
}

(
  while [ ! -f "$WORK/STOP" ]; do
    # Discard the backlog so a prompt read can never wake on a stale line.
    while read -u 3 -t 0.05 _drain 2>/dev/null; do :; done
    while read -u 4 -t 0.05 _drain 2>/dev/null; do :; done
    s="$(latest_public "$WORK/srv.out" 2>/dev/null || true)"
    c="$(latest_public "$WORK/cli.out" 2>/dev/null || true)"
    # Coordinated release: hand out addresses only when BOTH sides sit at
    # their prompt, then write both at the same instant. Each side punches
    # into the other's *current* socket — which a blocked side cannot replace
    # — so the hole-punch rendezvous is deterministic instead of a race
    # between two independent retry loops. (Releasing early made each side
    # punch at the peer's previous, already-replaced socket: windows missed
    # each other by seconds and the drill never converged.)
    if [ -n "$s" ] && [ -n "$c" ] && at_prompt "$WORK/srv.out" && at_prompt "$WORK/cli.out"; then
      echo "$c" >&3   # client addr → server
      echo "$s" >&4   # server addr → client
    fi
    sleep 0.5
  done
) &
FEEDER=$!

# --- echo target inside natA ---------------------------------------------------
inA python3 "$HERE/echo_target.py" 14012 > "$WORK/echo.log" 2>&1 &
PIDS+=("$!")
for i in $(seq 1 20); do grep -q listening "$WORK/echo.log" && break; sleep 0.2; done
ok "echo target up (natA:14012)"

# --- tunnel server (natA) + client (natB) ---------------------------------------
echo "== starting tunnel instances (manual exchange) =="
inA "$BIN" --config "$WORK/srv.toml" --role server --manual --no-tui \
  < "$WORK/srv.in" > "$WORK/srv.out" 2>&1 &
PIDS+=("$!")

sleep 2  # let the server STUN first so its mapping exists before the punch
inB "$BIN" --config "$WORK/cli.toml" --role client --manual --no-tui \
  < "$WORK/cli.in" > "$WORK/cli.out" 2>&1 &
PIDS+=("$!")

# --- checks: full flow ------------------------------------------------------------
echo "== checking the flow =="
wait_for "$WORK/srv.out" "tunnel is up" 45 || fail "server tunnel never came up"
wait_for "$WORK/cli.out" "tunnel is up" 45 || fail "client tunnel never came up"
grep -q "ASSIGNED natA" "$WORK/stun.log" && ok "natA STUN + DNAT mapping assigned"
grep -q "ASSIGNED natB" "$WORK/stun.log" && ok "natB STUN + DNAT mapping assigned"
grep -q "hole punched" "$WORK/srv.out" && ok "server punched (sent >= 1)"
grep -q "hole punched" "$WORK/cli.out" && ok "client punched (sent >= 1)"
grep -q "QUIC connection" "$WORK/srv.out" && ok "server QUIC side established"
grep -q "QUIC connection" "$WORK/cli.out" && ok "client QUIC side established"

# --- probe through the tunnel --------------------------------------------------------
if inB python3 "$HERE/probe_client.py" 14011 > "$WORK/probe.log" 2>&1; then
  ok "probe: exact echo through the NAT-simulated tunnel"
else
  fail "probe failed"; cat "$WORK/probe.log"
fi

# --- reconnect drill --------------------------------------------------------------------
if [ "$DRILL" = "1" ]; then
  echo "== reconnect drill: kill server, restart, recover =="
  # PIDS holds the wrapper pids from `inA ... &` (subshells around nsenter),
  # whose /proc cmdline is the script itself — so match the exec'd binary by
  # its unique config path instead.
  if pkill -f -- "$WORK/srv.toml"; then
    ok "server killed"
  else
    fail "server process not found"
  fi

  # echo target exits after one connection — bring it back for probe 2
  inA python3 "$HERE/echo_target.py" 14012 > "$WORK/echo2.log" 2>&1 &
  PIDS+=("$!")

  sleep 3
  mv "$WORK/srv.out" "$WORK/srv1.out" 2>/dev/null || true
  inA "$BIN" --config "$WORK/srv.toml" --role server --manual --no-tui \
    < "$WORK/srv.in" > "$WORK/srv.out" 2>&1 &
  PIDS+=("$!")
  ok "server restarted (fresh socket, fresh STUN mapping)"

  # wait_for would match the FIRST "tunnel is up" (already there); poll for a
  # second occurrence instead — that's the post-recovery one.
  # Budget: ~35s for the client's QUIC idle timeout to notice the dead server,
  # then two cached-address punch timeouts + backoff before a fresh prompt can
  # rendezvous with the restarted server's new mapping.
  recovered=0
  for i in $(seq 1 120); do
    n=$(sed 's/\x1b\[[0-9;]*m//g' "$WORK/cli.out" | grep -c "tunnel is up" || true)
    [ "$n" -ge 2 ] && { recovered=1; break; }
    sleep 1
  done
  if [ "$recovered" = "1" ]; then
    ok "client re-negotiated and reconnected (attempt recovered)"
  else
    fail "client still shows only one tunnel-up"
  fi

  if [ "$FAIL" = "0" ] && inB python3 "$HERE/probe_client.py" 14011 > "$WORK/probe2.log" 2>&1; then
    ok "probe 2: traffic flows after recovery"
  else
    fail "probe 2 failed"; cat "$WORK/probe2.log" 2>/dev/null || true
  fi
fi

# --- report ------------------------------------------------------------------------------
echo
if [ "$FAIL" = "0" ]; then
  echo "PASS — NAT simulation: full flow + reconnect OK"
  exit 0
else
  echo "FAIL — diagnostics:"
  echo "--- natA routes/link ---"; inA ip route 2>&1; inA ip -br link 2>&1
  echo "--- natB routes/link ---"; inB ip route 2>&1; inB ip -br link 2>&1
  echo "--- box nat table ---"; iptables -t nat -S 2>&1
  echo "--- live route gets ---"
  inA ip route get 172.16.0.2 2>&1 || true
  inA ip route get 10.0.0.254 2>&1 || true
  inB ip route get 172.16.0.1 2>&1 || true
  inB ip route get 10.1.0.254 2>&1 || true
  echo "--- netns of tunnel processes ---"
  echo "box  netns: $(readlink /proc/self/ns/net 2>/dev/null)"
  echo "natA netns: $(readlink /proc/"$NETA"/ns/net 2>/dev/null)"
  echo "natB netns: $(readlink /proc/"$NETB"/ns/net 2>/dev/null)"
  # PIDS holds wrapper pids (bash subshells), so scan /proc directly — this
  # also shows whether any tunnel process escaped its namespace.
  for d in /proc/[0-9]*; do
    cl="$(tr '\0' ' ' < "$d/cmdline" 2>/dev/null || true)"
    case "$cl" in
      *p2p-tunnel*) echo "pid ${d#/proc/} netns=$(readlink "$d/ns/net" 2>/dev/null) cmd=$cl" ;;
    esac
  done
  echo "--- watchdog ---"
  [ -f "$WORK/wd.heartbeat" ] && echo "heartbeat lines: $(wc -l < "$WORK/wd.heartbeat")" || echo "NO HEARTBEAT — watchdog never ran"
  cat "$WORK/wdA.log" "$WORK/wdB.log" 2>/dev/null || true
  echo "FAIL — logs:"
  for f in stun srv cli probe probe2; do
    [ -f "$WORK/$f.log" ] || [ -f "$WORK/$f.out" ] || continue
    echo "----- $f -----"; tail -20 "$WORK/$f.log" "$WORK/$f.out" 2>/dev/null
  done
  exit 1
fi