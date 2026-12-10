# p2p-tunnel

[![CI](https://github.com/andrewzuy/dojer2dojer/actions/workflows/ci.yml/badge.svg)](https://github.com/andrewzuy/dojer2dojer/actions/workflows/ci.yml)

A small Rust CLI that lets two machines behind NATs reach each other's
**private TCP services** — no ports to open, no relay server, no account.

The flow is: **you pick who serves** (client/server, with a live setup screen),
both sides discover their public addresses, exchange them automatically over
the **BitTorrent Mainline DHT**, punch through the NATs, and keep the tunnel
alive — re-negotiating automatically if it drops. The manual prompt is never
a silent fallback: it takes an explicit `--manual` flag (CLI mode only).

Type one address into the other machine, and a normal TCP tool (`ssh`,
`nc`, `curl`, …) works as if the two machines were on the same LAN.

- **STUN** (RFC 5389, hand-rolled) discovers each machine's public `ip:port`
- **Simultaneous UDP hole punching** opens the NAT hole
- **QUIC / TLS 1.3** (quinn) carries an encrypted, reliable byte pipe over the hole
- A **TCP↔QUIC stream bridge** turns the pipe into ordinary TCP connections
- A **live TUI** (ratatui + crossterm) visualizes the whole lifecycle — phase stepper, connection diagram, and scrolling event log — and auto-enables on any real terminal

```
┌────────────────────────┐                         ┌────────────────────────┐
│  Machine A (laptop)    │                         │  Machine B (home box)  │
│                        │  STUN servers (UDP)     │                        │
│  app ──TCP──► 127.0.0.1│◄────────────────────────│  127.0.0.1:22 ── sshd  │
│          :12345        │                         │                        │
│   (client role)        │                         │   (server role)        │
│  ┌───────────────────┐ │                         │ ┌───────────────────┐  │
│  │  QUIC (quinn)     │ │════ punched UDP hole ═══│ │  QUIC (quinn)     │  │
│  └─────────▲─────────┘ │                         │ └─────────▲─────────┘  │
│            │           │                         │           │            │
│  ┌─────────┴─────────┐ │   1. STUN   2. punch    │  ┌─────────┴─────────┐ │
│  │  ONE UDP socket   │ │   3. QUIC handshake     │  │  ONE UDP socket   │ │
│  │  STUN→punch→QUIC  │ │   4. TCP↔QUIC bridges   │  │  STUN→punch→QUIC  │ │
│  └───────────────────┘ │                         │  └───────────────────┘ │
└────────────────────────┘                         └────────────────────────┘
```

**The killer detail:** each side creates **one UDP socket up front and reuses
it for the entire session** — STUN discovery, hole punching, and finally the
QUIC endpoint (quinn takes ownership of it). Creating a new socket would get a
new NAT mapping and close the freshly-punched hole, so this reuse is what
makes the design work.

---

## Table of contents

1. [How it works](#how-it-works)
2. [Which side exposes the service](#which-side-exposes-the-service)
3. [Requirements](#requirements)
4. [Getting a binary](#getting-a-binary) and [Building from source](#building-from-source)
5. [Quick start (two machines, SSH to a home server)](#quick-start)
6. [DHT address exchange (the default)](#dht-address-exchange-the-default)
7. [Configuration reference](#configuration-reference-configtoml)
8. [CLI reference](#cli-reference)
9. [Examples](#examples)
10. [Security model](#security-model)
11. [Troubleshooting](#troubleshooting)
12. [Limitations](#limitations)
13. [Development](#development)
14. [License](#license)

---

## How it works

Everything below happens on **both** machines, in the same order. The setup
screen appears first, then the exchange, and each side ends with the same
story: **you pick who serves, both sides discover their addresses, exchange
them over the DHT, punch, handshake, and tunnel — retrying automatically if
it drops.**

### 1. Startup setup

The app asks for two things — the role and the setting for that role — and
validates them before anything else happens.

- **Role** (`client` | `server`): `--role` flag → `role` config key →
  interactive prompt. The two sides must pick **opposite** roles; each side
  simply is what it says it is (the role is also what seeds its DHT key
  derivation, see below).
- **Setting** — the one thing this machine does with the tunnel:
  - **client**: `127.0.0.1:<local_tcp_listen_port>` — the local port the
    tunnel is offered on.
  - **server**: `<remote_target_addr>` — the private service on this machine
    that tunneled traffic is delivered to.

The setting is validated at setup time (a reachable port number, a parseable
`ip:port`), so a config mistake surfaces immediately — not after the punch.

The address-exchange mode is *not* chosen here: it comes from the CLI flags
and the config (DHT when a usable `[dht]` table exists, manual otherwise).

### 2. STUN discovery

A raw RFC 5389 **Binding Request** is sent from THE
socket to each configured STUN server (manual implementation — no STUN
crate, because the socket must stay under our control for the later
phases). Each server gets up to 3 s, and the whole list is tried twice.
The response's `XOR-MAPPED-ADDRESS` attribute tells us the public
`ip:port` the rest of the internet sees for this socket.

### 3. Peer address exchange — the Mainline DHT

When a usable `[dht]` table is configured, the two sides exchange
addresses automatically — **no copy/paste, no accounts, no bots**:

1. From the shared `secret` (plus this machine's role) each side derives an
   ed25519 key pair and PUTs its announcement — a BEP 44 *mutable item*
   `<unix-ts> <ip:port> <role>` — under its own key. The peer's key is the
   derivation under the **opposite** role, so neither side has to publish
   any key material.
2. Each side polls the peer's record (bounded by `timeout_secs`, default
   120 s), re-PUTting its own record on every 10 s slice so a lost write
   converges. A record older than 10 minutes (by the publisher's clock) is
   treated as stale and ignored — a dead peer's address is never punched.
3. A background presence heartbeat re-PUTs the record every
   `announce_interval_secs` for the life of the process, keeping the
   timestamp fresh even while the tunnel is up.
4. If the timeout fires or the DHT is unreachable, the app logs the reason
   and **retries** the exchange. It never switches to the manual prompt on
   its own — that takes an explicit `--manual` flag.

Manual mode — `--manual`, or no usable `[dht]` table — is the unchanged
fallback: each side prints its address, you exchange them out-of-band, and
each enters the other's into the prompt (validated, re-prompted on bad
input). It is a **CLI-only** mode: there is no in-TUI toggle.

> **Addresses are session-scoped.** The port (and sometimes the IP) changes
> every time the process runs, and the NAT mapping goes away when the process
> exits or the binding expires. There is no persistent "tunnel address" —
> exchange a fresh address for every session.

### 4. UDP hole punching

Both sides repeatedly send a small UDP packet (a random 8-byte session
nonce) to the peer's public address, every `punch_interval_ms`
(default 500 ms). The moment a packet **from the peer's exact address**
arrives, the punch has succeeded on that side; anything from other senders is
ignored. Packets are sent for up to `punch_timeout_secs` (default 30 s).
Because both sides punch at the same time, typical cone NATs open within a
few seconds of both processes starting.

### 5. Self-signed certificate + QUIC handshake

A fresh **ECDSA P-256 self-signed certificate** (CN `p2p-tunnel`) is
generated in memory once the role is known. The server presents it; the client accepts
*any* certificate — see the [security model](#security-model) for what that
means in practice. **Both sides log the certificate's SHA-256 fingerprint** so
the two humans can compare it out-of-band, exactly like an SSH host-key
fingerprint.

The punched UDP socket is then handed to quinn, which takes ownership and
performs the TLS 1.3 / QUIC handshake over it.

### 6. TCP↔QUIC stream bridge

- **Client role:** a local TCP listener on `127.0.0.1:<local_tcp_listen_port>`
  accepts connections. Each accepted connection gets its **own bidirectional
  QUIC stream**, so several concurrent connections (multiple `ssh` sessions)
  are independent.
- **Server role:** each incoming QUIC stream gets its **own TCP connection**
  to the configured `remote_target_addr`.

Bytes are copied in both directions with **half-close semantics**: EOF in one
direction shuts down only that direction — the other keeps flowing until it
sees its own EOF. (This is what makes patterns like `echo x | ssh host cat`
work instead of dying.) If the server's target is unreachable, the client
sees a clean EOF rather than hanging.

### Reconnect behavior

The tunnel is a **reconnect supervisor**, not a one-shot process. When the
QUIC connection drops — or a STUN/punch/handshake step fails after the tunnel
starts — the supervisor backs off (2 s, 4 s, 8 s … capped at 30 s, full jitter, and
the backoff clock resets if the tunnel stayed up at least 30 s) and re-negotiates
everything from scratch: fresh STUN, fresh exchange, fresh punch, fresh
handshake, fresh tunnel. Each attempt gets a new NAT mapping and a new peer
address — nothing is reused. The escalation status line (`tunnel dropped —
retrying in …`) explains what is happening without interrupting the pane.

User abort (`q` / Esc / Ctrl-C) always exits cleanly. Setup errors and
structural errors (e.g. the port is already in use) exit with a non-zero
code and an actionable hint.

---

## Which side exposes the service

Roles are now **user-selected**, not derived from addresses, so the direction
is exactly what you configured:

- The **client** side offers the local port: anything dialed to
  `127.0.0.1:<local_tcp_listen_port>` on that machine is forwarded to the
  peer's target.
- The **server** side exposes the private service: anything tunneled arrives
  at `remote_target_addr` on that machine.

The two sides must choose **opposite** roles — each side simply is what it
configured. The role also seeds the DHT key derivation (each side looks for
the peer's record under the *opposite* role's key), so a same-role pair
never even finds each other's announcement: the exchange times out and
retries, which is the (loud) signal that one config is wrong.

**Tip that removes the fiddling:** put both keys in *every* machine's config —
`local_tcp_listen_port` (the port this machine will offer) and
`remote_target_addr` (the private service on this machine). Each side only
reads the key matching its chosen role, so you never need to predict which
role you'll get — you choose it at the setup screen.

---

## Requirements

- **Rust** (edition 2024; tested with cargo 1.93) — or grab a
  [CI-built static Linux binary](#getting-a-binary)
- **Outbound UDP** to a STUN server (default config uses Google/Cloudflare)
  and to the peer's public address
- **Two machines whose NATs are not symmetric** (see
  [Limitations](#limitations))
- For real use: a way to compare the two certificate fingerprints out-of-band
  (any chat) — the one comparison the tunnel does not automate

## Getting a binary

**Prebuilt binaries** are published on the
[GitHub Releases page](https://github.com/andrewzuy/dojer2dojer/releases).
Each release contains:

| Asset | Platform |
| --- | --- |
| `p2p-tunnel-vX.Y.Z-x86_64-unknown-linux-musl` | Linux x86_64 (static — no dependencies) |
| `p2p-tunnel-vX.Y.Z-aarch64-unknown-linux-musl` | Linux ARM64 (static — Raspberry Pi & co.) |
| `p2p-tunnel-vX.Y.Z-i686-unknown-linux-musl` | Linux i686 (32-bit x86, static — older / low-spec boxes) |
| `p2p-tunnel-vX.Y.Z-aarch64-apple-darwin` | macOS (Apple Silicon) |
| `p2p-tunnel-vX.Y.Z-x86_64-apple-darwin` | macOS (Intel) |
| `p2p-tunnel-vX.Y.Z-x86_64-pc-windows-msvc.exe` | Windows x86_64 |
| `SHA256SUMS` | SHA-256 checksums for the above |

The Release workflow (`.github/workflows/release.yml`) builds all of these
and publishes them automatically **when a `v*` tag is pushed** — or on demand
via *Actions → Release → Run workflow* (enter the tag to publish). Creating a
release is just:

```sh
git tag v0.1.0 && git push origin v0.1.0
```

Verify a download before running it:

```sh
sha256sum -c SHA256SUMS --ignore-missing
```

The Linux builds are fully static (musl) — no shared-library surprises on
minimal distros:

```sh
# e.g. on a bare Debian/Alpine box:
chmod +x p2p-tunnel-v0.1.0-x86_64-unknown-linux-musl
./p2p-tunnel-v0.1.0-x86_64-unknown-linux-musl
```

## Building from source

```sh
cargo build --release
# binary: target/release/p2p-tunnel

# or for a static 32-bit x86 (i686) Linux binary:
cargo build --release --target i686-unknown-linux-musl
```

The binary is self-contained (no runtime dependencies beyond the usual
libc/OS crypto).

---

## Quick start

Goal: from a laptop (behind any NAT), `ssh` into your home server's private
SSH — no router config, no public IP requirement, no relay.

### Step 1 — build on both machines

`cargo build --release` (or use the static CI binary on Linux).

### Step 2 — write the config on both machines

Pick the roles first (both sides must be opposite), then write the config.

**Home box** — exposes SSH (server role):

```toml
stun_servers = [
    "stun.l.google.com:19302",
    "stun.cloudflare.com:3478",
]

role = "server"

# The private service on THIS box to expose. Here: SSH on loopback.
remote_target_addr = "127.0.0.1:22"

# Automatic address exchange — paste the SAME secret on both machines.
[dht]
secret = "shared-secret"
```

**Laptop** — consumes the tunnel (client role):

```toml
stun_servers = [
    "stun.l.google.com:19302",
    "stun.cloudflare.com:3478",
]

role = "client"

# The port the laptop will offer, e.g. ssh -p 12345 user@127.0.0.1
local_tcp_listen_port = 12345

# Automatic address exchange — the SAME secret as the home box.
[dht]
secret = "shared-secret"
```

(Role can also be set per-run with `--role`, overriding the config key. If
neither is given, you get the role picker at startup.
See [Which side exposes the service](#which-side-exposes-the-service) and the
[Configuration reference](#configuration-reference-configtoml) for every key.)

### Step 3 — run on both machines

```sh
# home box
./target/release/p2p-tunnel
# laptop
./target/release/p2p-tunnel
```

Each machine shows the setup screen (role + setting). With a usable `[dht]`
table the address exchange is automatic — no flag needed. With `--manual`
(or no usable table) each machine prints its public address; exchange them
out-of-band and enter each one into the other's prompt:

```text
# home box                                        # laptop
Your public address is: 93.184.216.34:51000       Your public address is: 203.0.113.7:48000
Give it to the other party, then enter
their public address below.
Enter peer's public address (ip:port):            Enter peer's public address (ip:port):
203.0.113.7:48000                                 93.184.216.34:51000
```

### Step 4 — watch both sides connect

Within seconds (usually well under the 30 s punch timeout) both sides log
success. The log is the same story on both machines:

```text
role selected — setup complete                 # role + setting
DHT node bootstrapped — exchanging addresses over the Mainline DHT
discovered public address: 93.184.216.34:51000
announced our address on the DHT
peer address found on the DHT addr=203.0.113.7:48000
hole punched: packet received from peer  elapsed_ms=1412  sent=3
QUIC endpoint ready
QUIC connection established            # client
QUIC connection accepted                # server
tunnel is up — traffic is flowing
```

When the tunnel is up, both sides log the certificate fingerprint and the
local listener line (the client) / the target (the server):

```text
# laptop (client role)
  tunnel client listening — connect to 127.0.0.1:12345 (e.g. ssh -p 12345 user@127.0.0.1)

# home box (server role)
  tunnel server ready — forwarding incoming QUIC streams to 127.0.0.1:22
```

(If the fingerprints match what the other side printed, you've also done an
out-of-band certificate comparison — see [Security model](#security-model).)

### Step 5 — use it like a LAN

```sh
# on the laptop
ssh -p 12345 user@127.0.0.1
```

You're now in a shell on the home box. Every new local connection to
`127.0.0.1:12345` gets its own tunnel stream, so a second `ssh -p 12345`
window works concurrently.

### Step 6 — tear down

`Ctrl-C` / `q` / `Esc` on either side; both processes exit. The tunnel is
gone; next session, repeat from step 3 (addresses change every run).

If the tunnel drops on its own (NAT timeout, network flap, or a restart on
one side), the supervisor re-negotiates automatically — you don't repeat
steps — and only a terminal condition (e.g. setup errors) exits non-zero.

---

## DHT address exchange (the default)

When a usable `[dht]` table is configured — just a shared `secret` — both
machines exchange addresses automatically over the **BitTorrent Mainline
DHT** (BEP 5 + BEP 44), using the [`mainline`](https://crates.io/crates/mainline)
crate. No accounts, no bots, no copy/paste:

- Each side derives an ed25519 key pair from the shared secret and its
  **role**: `signing_key = ed25519(SHA-256("p2p-tunnel dht v1" <secret> <role>))`.
  The peer's key is the derivation under the **opposite** role — so both
  sides know where to look without exchanging any key material, and only
  someone holding the secret can write a record.
- Each side PUTs its announcement — a BEP 44 *mutable item*
  `<unix-ts> <ip:port> <role>` — under its own key, and GETs the peer's
  under the peer's key. The DHT storage nodes enforce the mutable item's
  sequence number, so a stale record can never masquerade as a newer one.
- The DHT node runs in **client mode** (outbound UDP only — both PUT and GET
  work behind NAT because responses return through the same mapping the
  query opened) and lives for the whole app: one node is created lazily on
  the first attempt and shared across attempts.

The exchange is **pull-only** (the DHT has no push channel), so the
supervisor polls the peer's record every 10 s, re-PUTting its own record on
the same cadence — a lost write converges within one window. Concretely:

- a record older than 10 minutes (by the publisher's clock) is treated as
  stale and ignored — a dead peer's address is never punched;
- a background **presence heartbeat** re-PUTs the record every
  `announce_interval_secs` for the life of the process, so the peer's
  staleness gate never rejects a live peer's record — even after a NAT
  rebind, the next attempt's fresh STUN + publish moves the record;
- a same-role record (both sides configured the same role) is rejected with
  a clear misconfiguration message instead of being punched;
- the record carries the role, and the lookup only ever reads the
  *opposite* role's key — a same-role pair never even finds each other.

This is **the default**, not an opt-in. The app **never falls back to the
manual prompt automatically** — an unreachable DHT, a bootstrap failure, or
a timeout is retried with a logged reason instead. The manual mode is only
entered by explicit operator desire: `--manual` at startup (CLI mode only —
there is no in-TUI toggle). `--dht` validates and errors early on a missing
table. Without a usable `[dht]` table the default is manual — there is
nothing else to run.

### Set it up

1. Pick a secret both operators agree on (any long random string — it never
   travels the network; only its SHA-256-derived keys do).
2. In each machine's `config.toml`, add a `[dht]` table with the **same**
   secret:

   ```toml
   [dht]
   secret = "shared-secret"   # identical on BOTH machines
   # timeout_secs = 120       # optional; default 120
   # announce_interval_secs = 60  # optional; presence heartbeat, 0 = off
   # bootstrap_nodes = ["router.bittorrent.com:6881"]  # optional
   ```

   Nothing else: no tokens, no peer ids, no per-machine values. The two
   configs differ only in the role/setting keys.
3. Run both sides:

   ```sh
   ./p2p-tunnel
   ```

   The exchange happens automatically — no flag needed. Each side
   bootstraps to the DHT (the public Mainline routers by default, or the
   `bootstrap_nodes` list), announces its address, and waits (up to
   `timeout_secs`) for the peer's. On success it proceeds straight to hole
   punching; on timeout or error it logs the reason and retries — switching
   to the manual prompt requires an explicit `--manual` flag.

### How it stays stale-safe

- It **only ever writes its own record** under its own role's key; records
  under the peer's key are only ever read, never modified — the two sides
  can never clobber each other.
- It **orders its own writes** by the mutable item's sequence number
  (read-modify-write), so concurrent retries never lose an update.
- It **rejects stale records by timestamp**: a record left over from a
  previous run would otherwise be accepted as a peer address whose NAT
  mapping is long gone. Records older than 10 minutes are ignored, and a
  *fresh* announcement from a peer that started before us is still
  accepted (future timestamps — the publisher's clock running ahead — are
  fine too).
- The **presence heartbeat** keeps a live peer's record fresh even while
  the tunnel is up, so the record the peer reads always points at a live
  socket; when the process exits, the record simply ages out.
- **Roles are not negotiated** — you pick yours at setup (and the role
  seeds the key derivation), so both sides always look in the right place.
  A same-role pair times out loudly rather than tunneling incorrectly.

The record format is `<unix-ts> <ip:port> <role>`; anything else under the
key (or nothing at all) is ignored until the deadline.

## Configuration reference (`config.toml`)

The file is optional to *find* (`--config` selects it, default `./config.toml`)
but required to *exist*. Note that **unknown keys are silently ignored** —
typing a key name wrong won't error out, so copy the shipped sample.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `stun_servers` | `["host:port", …]` | *(required, non-empty)* | STUN servers tried in order (hostnames OK, port defaults to 19302 if omitted). Each gets up to 3 s; the whole list is tried twice. |
| `role` | `"client"` \| `"server"` | unset | **This machine's role.** Optional: the `--role` flag wins over this key; when both are absent, the role is selected at the setup screen. The two sides must pick opposite roles — the role also seeds the DHT key derivation, so a same-role pair never finds each other's announcement. |
| `punch_interval_ms` | `u64` | `500` | Milliseconds between outbound hole-punch packets. |
| `punch_timeout_secs` | `u64` | `30` | Give up on hole punching after this long (the error includes how many packets were sent). |
| `keep_alive_interval_secs` | `u64` | `5` | Seconds between QUIC keep-alive PING packets sent while the tunnel is idle. Idle NAT devices drop the port mapping of a silent connection, so these small PINGs keep the tunnel alive; `0` disables keep-alive (the tunnel then dies after the NAT's idle timeout, typically a few minutes). |
| `local_tcp_listen_port` | `u16` | unset | **Read only if this machine is the client.** The `127.0.0.1` port that offers the tunnel (e.g. `12345`). Loopback only — never exposed to your LAN. |
| `remote_target_addr` | `"ip:port"` | unset | **Read only if this machine is the server.** The private TCP target on *this* machine's network that tunneled traffic is delivered to (e.g. `"127.0.0.1:22"`). |
| `[dht].secret` | `string` | unset | The shared secret for the DHT key derivation. Both sides must use the same value; without it the table is treated as unusable and the exchange falls back to manual. |
| `[dht].timeout_secs` | `u64` | `120` | How long to wait for the peer's DHT record before retrying the exchange. |
| `[dht].announce_interval_secs` | `u64` | `60` | How often to re-PUT our address while running — the presence heartbeat that keeps the record inside the peer's staleness gate. `0` disables the heartbeat. |
| `[dht].bootstrap_nodes` | `["ip:port", …]` | public Mainline routers | Bootstrap nodes for the DHT (hostnames OK). Point at a private/local testnet for drills or airgapped setups. |

The shipped sample `config.toml` (in the repo root) has the `role` key,
both side keys, and the `[dht]` table commented out with instructions;
copy it and edit.

## CLI reference

```
p2p-tunnel [OPTIONS]

Options:
      --config <CONFIG>   Path to the TOML config file [default: ./config.toml]
      --role <ROLE>       This machine's role: client | server
                         (wins over the `role` config key; if neither is
                         set, you get the setup-screen picker)
      --dht               Force the BitTorrent Mainline DHT exchange
                         (requires a `[dht]` table with a `secret`; errors
                         early otherwise). This is the default when a usable
                         table is configured.
      --manual            Force the manual "type the peer address" prompt
                         (CLI mode only) — opts out of the DHT default
      --tui               Show the live terminal UI (auto-enabled on a TTY)
      --no-tui            Force the plain log output, even on a TTY
      --verbose           Enable debug logging (RUST_LOG takes precedence if set)
  -h, --help              Print help
  -V, --version           Print version
```

**Live TUI.** When stdout is a real terminal the app runs a full-screen UI
(ratatui + crossterm) that visualizes the whole lifecycle:

```
┌ p2p-tunnel ──────────────────────────────────────────────────────────┐
┌ lifecycle ───────────────────────────────────────────────────────────┐
│ ✓ STUN ── ⠹ EXCHANGE ── · PUNCH ── · QUIC ── · TUNNEL                │
└──────────────────────────────────────────────────────────────────────┘
┌ connection ──────────────────────────────────────────────────────────┐
│  you   185.235.254.56:33710                                          │
│  peer  141.98.10.63:62771                                           │
│  role  client      cert  9a4f1c2e…b7d0                                │
└──────────────────────────────────────────────────────────────────────┘
┌ events ──────────────────────────────────────────────────────────────┐
│ own public address: 185.235.254.56:33710                            │
│ peer address: 141.98.10.63:62771                                    │
│ role: client                                                        │
└──────────────────────────────────────────────────────────────────────┘
 working on: EXCHANGE — waiting for peer    q to abort
```

The stepper fills in as each phase completes (✓ done, animated spinner
active, · pending, ✗ error), the connection panel shows both public
addresses, the chosen role, the exchange mode, the configured port/target,
and the fresh cert fingerprint, and the events panel is a scrolling log.
The header turns green on `CONNECTED` and red on error (which also fills
the events panel). Press **`q`** or **Esc** to abort. The exchange mode is
resolved once at startup from the CLI flags + config and never changes at
runtime — the manual prompt is a CLI-only mode.

To the right of the main body (on terminals wide enough — 100+ columns —)
is a **debug-log window** that shows a timestamped timeline of every
event in the `dht` module — each bootstrap/publish/lookup step, record
validation (and what got rejected), and the high-level pipeline events
mirrored into it. The shared secret is scrubbed out of every line before
it is stored. Press **`d`** to hide
or show the window (the **`Ctrl-d`** key also toggles it while a prompt
is being edited) and **`c`** to clear it. The debug lines are always
kept in-process (bounded to the last 200 lines), even when the window is
hidden, so toggling it back on shows recent history. It's
auto-enabled only when stdout is a TTY — when piped or redirected the
original plain logging is used, and `--no-tui` forces that path while
`--tui` forces the UI (handy for testing). When the TUI is active, `tracing`
logging is silenced so the stderr formatter never interleaves with the
alternate screen; the TUI is the single source of truth. `RUST_LOG` is
ignored in that case (the TUI is the output).

The startup setup screen (role + setting) runs first: pick the role, fill
the setting, and hit Enter to validate. The screen shows the resolved
exchange mode (dht / manual) as a read-only badge — the mode comes from the
CLI flags and the config, never from the TUI.

Logging levels (non-TUI path): `info` by default (the lines shown in the
quick start), `--verbose` or `RUST_LOG=debug` for per-packet/per-round
detail (every punch packet sent, every ignored non-peer packet, STUN round
timing, …).

On success the process exits 0 when the tunnel ends; on failure it prints
`error: <details>` plus an actionable `hint:` line to stderr and exits 1.

---

## Examples

### SSH to a home server (the canonical use case)

As in the [quick start](#quick-start): laptop's `config.toml` has the
`client` role and `local_tcp_listen_port = 12345`, the home box has the
`server` role and `remote_target_addr = "127.0.0.1:22"`, then on the laptop:

```sh
ssh -p 12345 user@127.0.0.1
```

Works with any SSH option: `scp -P 12345 user@127.0.0.1:/path/file .`,
`ssh -p 12345 -L 8080:localhost:8080 user@127.0.0.1`, etc.

### `nc` / any plain TCP service

Expose a private HTTP server, a game port, a database, anything:

```toml
# server role — exposes the service
remote_target_addr = "192.168.1.20:8080"
```

```sh
# client role, local_tcp_listen_port = 18080
curl http://127.0.0.1:18080/
nc 127.0.0.1 18080
```

### Several simultaneous connections

Each local TCP connection to the client's port maps to its own QUIC stream
and its own target connection on the server side — no sharing, no
interleaving. Open as many `ssh -p 12345 user@127.0.0.1` sessions as you
like; each is independent, and one closing doesn't affect the others (the
tunnel itself stays up until the QUIC connection drops).

### Reaching the tunnel from another device (phone, tablet)

The client-side listener binds `127.0.0.1` only — deliberately, so nothing
else on your LAN can touch the tunnel port. From another device, hop through
the laptop with a standard SSH local-forward:

```sh
# on the phone (or any device that can reach the laptop over the LAN)
ssh -L 12345:127.0.0.1:12345 me@laptop.local
# then connect to 127.0.0.1:12345 on the phone
```

### Piping without a full session

Half-close is respected, so one-shot transfers behave — data goes in, output
comes back, and the connection closes cleanly with EOF:

```sh
# one-shot command; stdout comes back over the tunnel
ssh -p 12345 user@127.0.0.1 'uptime'

# stream a file through the tunnel to a remote command
cat file.txt | ssh -p 12345 user@127.0.0.1 'tar xzf - -C /tmp'
```

---

## Security model

Read this before using it anywhere sensitive.

- **Transport encryption is real.** QUIC mandates TLS 1.3: the channel is
  confidential and integrity-protected, and the handshake's cryptographic
  signatures *are* still verified — the permissive part is purely the *trust*
  decision (any certificate is accepted), not the math.
- **Identity is *not* verified.** The client accepts *any* server
  certificate — no chain validation, no hostname check. An attacker on a
  path where they can intercept your UDP flow could in principle terminate
  and re-wrap it. This is an explicit PoC trade-off, not an oversight.
- **Mitigation: fingerprint comparison.** Both sides log the SHA-256
  fingerprint of the certificate in use at session start (the line shown in
  the quick start). Compare them out-of-band — the same way you'd compare an SSH
  host key — and a MITM is detected.
- **The local listener is loopback-only** (`127.0.0.1`), so devices on your
  LAN can't reach the tunnel port directly.
- **The shared secret never travels the network** — it only seeds the
  SHA-256/ed25519 key derivation for the DHT records, so only the two
  operators who share it can write (or find) each other's announcement.
  The record payload itself is just a timestamp, an `ip:port` and a role;
  the DHT storage nodes see the record's public key and that payload, never
  the secret.
- **Planned hardening:** certificate fingerprint pinning (a shared
  out-of-band secret checked automatically). Until that lands, treat this as
  a tunnel between two *known, mutually trusted* peers — like an ad-hoc SSH
  setup with `StrictHostKeyChecking=accept-new`.

## Troubleshooting

| Symptom | Likely cause | What to do |
|---------|--------------|------------|
| `STUN discovery failed` | No internet, outbound UDP blocked, or **CGNAT** (carrier-grade NAT — the "public" address the carrier assigns can't receive inbound traffic) | Check connectivity / firewall. If you're on a mobile hotspot or CGNAT, this MVP can't traverse that (TURN fallback is planned). Try the other network. |
| `hole punching timed out after …s (sent N punch packets)` | Stale peer address (their NAT binding expired or their process restarted), or one side behind a **symmetric NAT** | Re-run *both* sides and exchange fresh addresses within the same session. If one side is on a mobile hotspot, expect failure (symmetric NAT). |
| Punch succeeds, then `QUIC handshake` error | Middlebox interference, or the peer process exited mid-handshake | Retry on both sides. If persistent, a middlebox may be mangling the flow. |
| `… is required for the … role` error at startup | Your config is missing the key for the role you picked | Add `remote_target_addr` (server role) or `local_tcp_listen_port` (client role) — easiest: set **both** in every config, per the [tip](#which-side-exposes-the-service). |
| The exchange times out with no peer record ever found | Both sides picked the same role (the DHT keys are role-derived, so a same-role pair never finds each other), or the two configs use different `[dht].secret` values | Fix one side's role (`--role` or the `role` key) and/or make the secrets identical, then re-run. |
| Tunnel up, but the target connection dies instantly (client sees EOF) | `remote_target_addr` isn't reachable from the server machine | Test locally on the server machine (`nc 127.0.0.1 22`); fix the target, then re-run. The server logs a `cannot reach target; closing stream` warning. |
| `bind local TCP listener … (is the port already in use?)` | The local port is taken by another process (or a zombie previous run) | Pick another `local_tcp_listen_port`, or kill the old process. |
| It worked once and never again | NAT bindings / public addresses are ephemeral; some NATs age out mappings quickly | The supervisor retries automatically — the tunnel re-negotiates on its own. If it never recovers, stale config or a dead peer is the likely cause: fix that, then re-run. |

General debug moves:

- `--verbose` (or `RUST_LOG=debug`) on **both** sides: you'll see each punch
  packet, each STUN round, and exactly where things stop.
- `RUST_LOG=trace` on one side for maximum noise.
- Confirm the **role lines** point the tunnel the direction you expect (see
  [Which side exposes the service](#which-side-exposes-the-service)).

## Limitations

- **IPv4 only** for the punched socket (`0.0.0.0` bind). IPv6 would need no
  punching at all — it's a future item.
- **One tunnel per run.** The supervisor re-negotiates automatically, but the
  process itself is single-flight: it runs one tunnel at a time, and there is
  no persistent signaling channel across restarts — each session re-exchanges
  addresses. Multiplexing refinements are future work.
- **No persistent signaling.** Addresses are session-scoped; after a process
  restart, re-run both sides (the supervisor handles in-process drops, not
  fresh pairings).
- **Simultaneous hole punching works best against *cone* NATs.** Symmetric
  NATs / CGNAT (common on mobile hotspots) will typically fail the punch
  within the timeout — a TURN relay fallback is on the roadmap.
- **One listen port and one target per side** (though concurrent
  *connections* through them are fully supported).
- **MVP trust model** (accept-any cert) — see [Security model](#security-model).

## Development

```sh
cargo build                # compile
cargo test                 # ~101 tests (96 unit + 5 integration)
cargo clippy --all-targets -- -D warnings
cargo fmt --all -- --check
cargo run -- --verbose     # run with debug logging
```

**Tests** cover STUN encode/parse (incl. edge cases: unknown attrs, wrong
transaction IDs, v4/v6), punch timing/filtering/timeout, role validity,
cert/fingerprint construction, the bridge's copy + half-close semantics
(via in-memory `tokio::io` streams), setup validation (role flag precedence,
setting validation, exchange-mode resolution), the supervisor's
retry/backoff decisions, and — as unit tests — the DHT key derivation,
announcement encode/decode (staleness gate, same-role rejection, malformed
records) and bootstrap-list resolution. The integration tests
(`tests/dht_exchange.rs`) run two `DhtRegistry` instances against a *local*
mainline `Testnet` (three seeded nodes on 127.0.0.1 — no public routers):
the two-way publish/lookup round trip, record supersession, and the
silent-peer case; `tests/tui_prompt.rs` covers TUI prompt round-trips
through the event channel. By project decision there is deliberately **no
loopback test of the QUIC server+client path** (one machine playing both
roles is ambiguous); the real handshake is validated in two-machine tests.

**CI** (`.github/workflows/ci.yml`) runs on every push/PR: lint (fmt + clippy
`-D warnings`), release build + tests on a Linux/macOS/Windows matrix, and a
static `x86_64-unknown-linux-musl` binary artifact.

**Phase 12** (real-world NAT validation) is in progress; `tests/nat-sim/`
contains helpers for a local two-NAT simulation (network namespaces +
iptables): a fake STUN server that *is* the NAT, a TCP echo target, and a
probe client.

**Local two-process drill** (`tests/drill/run_drill.sh`): wires two real
`p2p-tunnel` processes over loopback — a loopback STUN reflector, a local
DHT testnet (`examples/dht_testnet.rs`: three seeded mainline nodes on
127.0.0.1, printed as `BOOTSTRAP` lines and fed to both configs as
`bootstrap_nodes`), and a line-echo TCP target — and exercises bring-up,
echo through the tunnel, the presence heartbeat (including that heartbeat
re-PUTs do *not* kill the tunnel), and a peer restart (new "public"
address + a fresh DHT record) with re-negotiation.

### Repository layout

```
.
├── .github/workflows/
│   ├── ci.yml                 # CI: lint + build/test on Linux/macOS/Windows + static musl binary
│   └── release.yml            # tag → prebuilt binaries published as a GitHub Release
├── Cargo.toml / Cargo.lock
├── config.toml                # sample configuration
├── PROGRESS.md                # implementation scratchpad — phase-by-phase state
├── README.md                  # this file
├── examples/
│   └── dht_testnet.rs         # local mainline DHT testnet for the drill/tests
├── tests/
│   ├── dht_exchange.rs        # integration test: two registries over a local Testnet
│   ├── tui_prompt.rs          # integration test: TUI prompt channel round-trip
│   ├── nat-sim/               # Phase 12 helpers: fake STUN/NAT, echo target, probe client
│   └── drill/                 # local two-process drill: loopback STUN, echo target, runner
└── src/
    ├── main.rs                # boot, wiring, error hints
    ├── supervisor.rs          # reconnect supervisor: one attempt = exchange → STUN → punch → QUIC → tunnel
    ├── setup.rs               # startup setup: role/setting resolution + validation
    ├── config.rs              # Config::load (serde/toml)
    ├── cli.rs                 # clap CLI + peer-address prompt/parsing
    ├── stun.rs                # manual RFC 5389 client (encode/parse/discover)
    ├── punch.rs               # hole punching loop
    ├── role.rs                # role validity + cross-check symmetry
    ├── quic.rs                # certs, verifier, endpoint, connect/accept
    ├── tunnel.rs              # TCP↔QUIC bridges (client + server sides)
    ├── dht.rs                 # Mainline DHT exchange: key derivation, records, registry, heartbeat
    ├── debug_log.rs           # bounded scrubbed ring buffer + tracing collector layer feeding the debug window
    ├── tui.rs                 # ratatui/crossterm render loop, setup screen, inline prompt editor, debug window
    └── tui_state.rs           # TUI state (phases, logs, setup form) shared via an event channel
```

`tests/` is the cargo integration-test directory; `tests/nat-sim/` and
`tests/drill/` hold Python helpers for the manual drills.

The full development plan lives in `plan.md` (repo parent directory);
`PROGRESS.md` tracks what is done and what the next phase needs.

## License

MIT — see `LICENSE`.
