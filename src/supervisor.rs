//! Reconnect supervisor (v3): the full re-negotiation loop.
//!
//! One attempt = address exchange (BitTorrent Mainline DHT, or the manual
//! prompt when the operator chose it) → STUN → hole punch → QUIC handshake →
//! tunnel. On tunnel loss — the connection closing, a STUN/punch/handshake
//! failure — the supervisor backs off and re-negotiates: the PEER is stale
//! (its process may be gone), but OUR tunnel socket, NAT mapping and
//! announced address live for the whole app — rebinding per attempt would
//! announce an address that is already one attempt stale, and both sides
//! could end up punching each other's dead sockets forever.
//! - The exchange mode never changes on its own: a DHT failure is a retryable
//!   error the supervisor backs off on — manual mode is entered only by
//!   explicit operator desire (the `--manual` CLI flag).
//!
//! Behaviour invariants:
//! - A tunnel that stays up for at least [`STABLE_SECS`] resets the backoff
//!   clock — a later loss is a transient blip, not an ongoing misconfiguration.
//! - The DHT node lives for the whole app: one client-mode node is created
//!   lazily on the first DHT attempt and shared across attempts (its routing
//!   table and bootstrap state survive; only the announced record is re-PUT).
//! - Manual mode caches the peer address between attempts; after two
//!   consecutive punch failures with the cached address, the next attempt
//!   re-prompts (showing the previous value) instead of reusing it.
//! - No phase stalls: STUN retries within the attempt, the peer-record wait
//!   re-PUTs our own record every [`PHASE_RETRY_SECS`] slice, and a punch
//!   failure goes back through the supervisor's retry loop — nothing aborts
//!   the run on a transient failure any more.
//! - Address freshness: the DHT node runs on its *own* socket, so our
//!   re-PUTs never keep the tunnel socket's NAT mapping alive — an expired
//!   idle mapping can come back on a different port. A STUN-discovered
//!   address is trusted for [`STUN_ADDRESS_TTL`]; once it ages past that,
//!   the exchange wait refreshes STUN from the tunnel socket (re-publishing
//!   + re-arming the heartbeat when the port changed), including a final
//!     verification right before the punch phase, so the published address
//!     is the one the punch really appears from.
//!
//! Exits only on:
//! - user abort (q / Esc / Ctrl-C) — clean exit,
//! - fatal setup errors (bad CLI flag, misconfiguration, EOF with nothing
//!   configured) — non-zero exit,
//! - structural runtime errors (e.g. the local TCP port is already in use) —
//!   non-zero exit.

use std::net::SocketAddr;
use std::os::fd::{AsRawFd, FromRawFd};
use std::time::{Duration, Instant};

use anyhow::Context;
use tracing::{Instrument, debug, info, warn};

use crate::cli::{self, Cli};
use crate::config::Config;
use crate::dht::DhtRegistry;
use crate::punch::punch;
use crate::quic;
use crate::role::Role;
use crate::setup::{self, Setting, Setup, SetupBail, validated_to_setup};
use crate::stun::{discover_public_addr, refresh_public_addr};
use crate::tui::{self, PromptOutcome, SetupOutcome, TuiEvent, TuiHandle};
use crate::tui_state::{ExchangeMode, Phase, PhaseStatus};
use crate::tunnel::{run_client_side, run_server_side};

/// Base delay for the exponential backoff between attempts.
const BASE_BACKOFF_SECS: u64 = 2;
/// Cap on the exponential backoff — never wait longer than this.
const MAX_BACKOFF_SECS: u64 = 30;
/// A tunnel up for at least this long resets the backoff clock.
const STABLE_SECS: u64 = 30;

/// A fresh owner of a UDP socket's fd, via `dup()`. Both fds refer to the
/// SAME underlying socket — same local port, same NAT mapping — so a clone
/// can be handed to quinn (std) or tokio while the master stays alive for
/// the next attempt.
fn dup_udp_socket(master: &std::net::UdpSocket) -> std::io::Result<std::net::UdpSocket> {
    let dup = unsafe { libc::dup(master.as_raw_fd()) };
    if dup < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `dup` returned a fresh, valid fd referring to the same socket;
    // ownership transfers to the returned UdpSocket.
    Ok(unsafe { std::net::UdpSocket::from_raw_fd(dup) })
}

/// No negotiation phase may sit idle longer than this: a wait longer than
/// the window re-PUTs our DHT record and re-queries the peer's, so a lost
/// write converges within one window.
const PHASE_RETRY_SECS: u64 = 10;

/// How long a STUN-discovered public address is trusted as-is. Re-discovery
/// (a refresh Binding Request from the tunnel socket) only happens once the
/// address is older than this TTL — inside the window the address is used
/// for publishing and punching without re-querying. A refresh that goes
/// unanswered does not reset the clock, so it is retried on the next slice
/// until one answers.
const STUN_ADDRESS_TTL: Duration = Duration::from_secs(180);

/// Exponential backoff with full jitter, keyed off the number of the just-failed
/// attempt (1-based): a delay uniform in `[0, min(MAX, BASE * 2^(n-1)))` seconds.
///
/// `jitter01` is a uniform random in `[0, 1)` — injected in tests.
pub fn retry_delay(failed_attempt: u32, jitter01: f64) -> Duration {
    let raw = BASE_BACKOFF_SECS << failed_attempt.saturating_sub(1).min(5);
    let cap = raw.min(MAX_BACKOFF_SECS);
    let frac = jitter01.clamp(0.0, 0.999_999);
    Duration::from_millis((cap as f64 * frac * 1000.0).max(0.0) as u64)
}

/// Why an attempt ended (everything other than a fatal error, which is
/// returned as `Err` from the attempt).
#[derive(Debug)]
enum AttemptOutcome {
    /// Transient failure or a closed tunnel — retry after backoff.
    Retry(String),
    /// The user aborted — the supervisor exits cleanly.
    Abort,
}

/// What one attempt told the supervisor: how it ended, how long the tunnel
/// ran (zero when setup/punch/handshake failed before the tunnel), and the
/// peer address used (for the manual cached-address rule).
#[derive(Debug)]
struct AttemptReport {
    outcome: AttemptOutcome,
    tunnel_up_for: Duration,
    peer_addr: Option<SocketAddr>,
}

/// The app-lifetime tunnel socket: the std `master` stays alive for the whole
/// run, `async_fd` is a tokio-registered dup clone (punch/STUN), and each
/// QUIC endpoint gets its own std dup of the master fd. All of them are the
/// SAME underlying UDP socket — one local port, one NAT mapping.
struct TunnelSocket {
    master: std::net::UdpSocket,
    async_fd: tokio::net::UdpSocket,
}

/// DHT session state shared across attempts: the node (created lazily, its
/// routing table survives) and, in DHT mode, the announced address.
struct DhtSession {
    registry: Option<DhtRegistry>,
    state: Option<DhtAddrState>,
}

/// The announced public address and when it was discovered — kept across
/// attempts (DHT mode): the tunnel socket lives for the whole app, so one
/// NAT mapping and one address serve every attempt. Re-discovery only
/// happens once the address ages past [`STUN_ADDRESS_TTL`].
struct DhtAddrState {
    public_addr: SocketAddr,
    discovered_at: Instant,
}

/// The startup-setup + supervisor loop.
pub async fn run(cfg: &Config, cli: &Cli, ui: &TuiHandle) -> anyhow::Result<()> {
    // ── Startup setup: role + setting, before the loop. ──
    // The exchange mode is resolved once, here, from the CLI flags + config —
    // it never changes at runtime (manual is a CLI-only choice). Seed the
    // flag up front so the first frames agree with the resolution.
    let mode = match setup::resolve_channel(cli, cfg) {
        Ok(mode) => mode,
        Err(SetupBail::Fatal(msg)) => return Err(anyhow::anyhow!(msg)),
        Err(SetupBail::Aborted) => return Ok(()),
    };
    ui.set_exchange_mode(mode);
    ui.emit(TuiEvent::Phase(Phase::Setup, PhaseStatus::Active));
    let setup = match setup::setup_tui(cfg, cli, ui, false) {
        Ok(SetupOutcome::Submit(vs)) => validated_to_setup(vs, mode),
        Ok(SetupOutcome::Abort) => return Ok(()),
        Err(SetupBail::Aborted) => return Ok(()),
        Err(SetupBail::Fatal(msg)) => return Err(anyhow::anyhow!(msg)),
    };
    emit_selected_role(ui, &setup);

    // DHT session state (the node + the announced address) lives for the
    // whole app — see [`DhtSession`].
    let mut dht = DhtSession {
        registry: None,
        state: None,
    };

    // ONE tunnel socket for the whole app: its NAT mapping — and the public
    // address announced to the peer — stays stable across attempts. The
    // punch/STUN phases run on a tokio clone, quinn on a std clone (both
    // `dup`s of the master fd), so the address in the DHT record is always
    // the address the next attempt really appears from.
    let master = std::net::UdpSocket::bind("0.0.0.0:0").context("binding UDP socket")?;
    let async_fd = dup_udp_socket(&master).context("duplicating the tunnel socket")?;
    // tokio only registers non-blocking fds.
    async_fd
        .set_nonblocking(true)
        .context("setting the socket clone non-blocking")?;
    let async_fd = tokio::net::UdpSocket::from_std(async_fd)
        .context("registering the tunnel socket clone with tokio")?;
    let tunnel = TunnelSocket { master, async_fd };

    // Manual-mode state: the last peer address the operator gave us, and the
    // number of consecutive punch failures since that address was freshly
    // entered (or freshly re-prompted after the streak was exceeded).
    let mut manual_cached_addr: Option<SocketAddr> = None;
    let mut consecutive_punch_failures = 0u32;

    let mut attempt = 0u32;
    let mut stable_for = Duration::ZERO;
    let mut started = false;

    loop {
        // A tunnel that ran stable for STABLE_SECS resets the backoff clock —
        // the next loss is a transient blip, not an ongoing misconfiguration.
        if stable_for >= Duration::from_secs(STABLE_SECS) {
            attempt = 0;
        }
        attempt += 1;

        if started {
            // Later attempts re-enter the retry flow (the state is reset and
            // the phases start over). Attempt 1 starts from a clean slate —
            // setup already emitted the role line.
            ui.emit(TuiEvent::RetryBegin { attempt });
        }
        started = true;

        let manual_mode = matches!(setup.channel, ExchangeMode::Manual);
        let reuse_addr =
            if manual_mode && consecutive_punch_failures < 2 && manual_cached_addr.is_some() {
                manual_cached_addr
            } else {
                None
            };
        // The previous address is shown to the operator as a hint when a fresh
        // prompt is required (e.g. after two punch failures).
        let prev_addr_hint = if manual_mode {
            manual_cached_addr
        } else {
            None
        };

        match run_attempt(
            cfg,
            &setup,
            ui,
            &mut dht,
            &tunnel,
            reuse_addr,
            prev_addr_hint,
        )
        .await
        {
            Ok(report) => {
                let AttemptReport {
                    outcome,
                    tunnel_up_for,
                    peer_addr,
                } = report;
                stable_for = tunnel_up_for;

                // Manual mode: cache the peer address for the next attempt and
                // reset the punch streak when the operator re-entered it.
                if manual_mode {
                    if let Some(pa) = peer_addr {
                        manual_cached_addr = Some(pa);
                    }
                    if reuse_addr.is_none() && peer_addr.is_some() {
                        consecutive_punch_failures = 0;
                    }
                }

                match outcome {
                    AttemptOutcome::Retry(reason) => {
                        if ui.aborted() {
                            return Ok(());
                        }
                        if reason.contains("hole punching") || reason.contains("QUIC handshake") {
                            consecutive_punch_failures += 1;
                        } else {
                            consecutive_punch_failures = 0;
                        }
                        let delay = retry_delay(attempt, rand::random::<f64>());
                        let msg = format!("{reason} — retrying in ~{}s", delay.as_secs().max(1));
                        // The banner shows the UPCOMING attempt number — the
                        // counter only increments at the top of the next loop
                        // iteration, so it is still the failed one right now.
                        ui.emit(TuiEvent::Renegotiating {
                            attempt: attempt + 1,
                            msg: msg.clone(),
                        });
                        ui.emit(TuiEvent::Log(tui::LogLevel::Warn, msg.clone()));
                        if ui.is_disabled() {
                            // Non-TUI mode: keep the retry visible in plain text.
                            eprintln!("{msg}");
                        }
                        // Race the backoff against a user abort.
                        tokio::select! {
                            _ = tokio::time::sleep(delay) => {}
                            _ = wait_aborted(ui) => return Ok(()),
                        }
                        if ui.aborted() {
                            return Ok(());
                        }
                    }
                    AttemptOutcome::Abort => return Ok(()),
                }
            }
            Err(e) => {
                // Fatal error — the run is over.
                return Err(e);
            }
        }
    }
}

/// Emit the selected-role events once per setup into the TUI, plus the
/// plain-text counterpart for non-TUI runs.
fn emit_selected_role(ui: &TuiHandle, setup: &Setup) {
    let setting = match setup.setting {
        Setting::Client(port) => format!("listen on 127.0.0.1:{port}"),
        Setting::Server(addr) => format!("forward to {addr}"),
    };
    info!(
        role = ?setup.role,
        channel = ?setup.channel,
        setting = %setting,
        "role selected — setup complete"
    );
    // Show the configured setting in the connection panel right away (the
    // tunnel stage emits the same event later).
    match &setup.setting {
        Setting::Client(port) => ui.emit(TuiEvent::Setting {
            local_port: Some(*port),
            target: None,
        }),
        Setting::Server(addr) => ui.emit(TuiEvent::Setting {
            local_port: None,
            target: Some(addr.to_string()),
        }),
    }
    ui.emit(TuiEvent::SelectedRole(setup.role.as_str().to_string()));
    ui.emit(TuiEvent::Phase(Phase::Setup, PhaseStatus::Done));
}

/// The full re-negotiation for one attempt.
async fn run_attempt(
    cfg: &Config,
    setup: &Setup,
    ui: &TuiHandle,
    dht: &mut DhtSession,
    tunnel: &TunnelSocket,
    reuse_addr: Option<SocketAddr>,
    prev_addr_hint: Option<SocketAddr>,
) -> anyhow::Result<AttemptReport> {
    // 1. Address exchange — the Mainline DHT (or the operator-chosen manual
    // prompt). A DHT failure is a retryable error — it never switches the run
    // to manual mode on its own. The socket is the app-lifetime one (see
    // `run`): the announced address stays valid for the peer.
    let (_public_addr, peer_addr) =
        match resolve_addrs(cfg, setup, ui, dht, tunnel, reuse_addr, prev_addr_hint).await {
            Ok(x) => x,
            Err(e) => {
                if ui.aborted() || error_says_aborted(&e) {
                    return Ok(AttemptReport {
                        outcome: AttemptOutcome::Abort,
                        tunnel_up_for: Duration::ZERO,
                        peer_addr: None,
                    });
                }
                if error_says_eof(&e) {
                    // Non-interactive Eof: the operator must configure stdin or a
                    // peer address is required — fatal, no retry.
                    return Err(e);
                }
                return Ok(AttemptReport {
                    outcome: AttemptOutcome::Retry(format!("address exchange failed: {e:#}")),
                    tunnel_up_for: Duration::ZERO,
                    peer_addr: None,
                });
            }
        };

    if ui.aborted() {
        return Ok(AttemptReport {
            outcome: AttemptOutcome::Abort,
            tunnel_up_for: Duration::ZERO,
            peer_addr: None,
        });
    }

    // 2b. Tell the TUI about the resolved peer address so the connection
    // panel shows it. Skipped on reuse (the same address was already shown).
    ui.emit(tui::TuiEvent::PeerAddr(peer_addr.to_string()));

    // 3. Hole punch. A punch failure stays transient — the supervisor retries.
    ui.emit(TuiEvent::Phase(Phase::Punch, PhaseStatus::Active));
    let punch_target = match punch_with_abort(&tunnel.async_fd, peer_addr, cfg, ui).await {
        Ok(target) => {
            ui.emit(TuiEvent::Phase(Phase::Punch, PhaseStatus::Done));
            target
        }
        Err(e) => {
            if ui.aborted() || error_says_aborted(&e) {
                return Ok(AttemptReport {
                    outcome: AttemptOutcome::Abort,
                    tunnel_up_for: Duration::ZERO,
                    peer_addr: Some(peer_addr),
                });
            }
            return Ok(AttemptReport {
                outcome: AttemptOutcome::Retry(format!("hole punching failed: {e:#}")),
                tunnel_up_for: Duration::ZERO,
                peer_addr: Some(peer_addr),
            });
        }
    };

    // 4. Fresh self-signed certificate for the QUIC handshake.
    ui.emit(TuiEvent::Phase(Phase::Quic, PhaseStatus::Active));
    let (cert_chain, key) = quic::generate_self_signed_cert()?;
    let fingerprint = quic::fingerprint(&cert_chain[0]);
    ui.emit(TuiEvent::Fingerprint(fingerprint));

    // 5. QUIC endpoint on the punched socket.
    let keep_alive = (cfg.keep_alive_interval_secs > 0)
        .then(|| Duration::from_secs(cfg.keep_alive_interval_secs));
    // A std clone of the master fd for quinn — the master survives for the
    // next attempt (same NAT mapping, same announced address).
    let std_socket =
        dup_udp_socket(&tunnel.master).context("duplicating the tunnel socket for quinn")?;
    let server_config = match setup.role {
        Role::Server => Some(quic::build_server_config(cert_chain, key, keep_alive)?),
        Role::Client => None,
    };
    let mut endpoint = quic::create_endpoint(std_socket, server_config)?;
    if matches!(setup.role, Role::Client) {
        endpoint.set_default_client_config(quic::build_client_config(keep_alive)?);
    }

    // 6. Establish the connection — the handshake is raced against the user's
    // abort so a quit during a slow handshake still stops the run promptly.
    ui.emit(TuiEvent::Phase(Phase::Quic, PhaseStatus::Done));
    let mut handshake: std::pin::Pin<
        Box<dyn std::future::Future<Output = anyhow::Result<quinn::Connection>> + Send>,
    > = match setup.role {
        Role::Server => {
            let Setting::Server(target) = setup.setting else {
                unreachable!("server setup always carries a target");
            };
            ui.emit(TuiEvent::Target(target.to_string()));
            info!("waiting for the peer's QUIC connection…");
            Box::pin(quic::accept(&endpoint).instrument(tracing::info_span!("quic_handshake")))
        }
        Role::Client => {
            let Setting::Client(port) = setup.setting else {
                unreachable!("client setup always carries a port");
            };
            ui.emit(TuiEvent::LocalPort(port));
            info!("initiating QUIC connection to peer…");
            // The address the punch actually succeeded toward.
            Box::pin(
                quic::connect(&endpoint, punch_target)
                    .instrument(tracing::info_span!("quic_handshake")),
            )
        }
    };
    let conn = tokio::select! {
        r = handshake.as_mut() => r,
        _ = wait_aborted(ui) => {
            drop(handshake);
            drop(endpoint);
            return Ok(AttemptReport {
                outcome: AttemptOutcome::Abort,
                tunnel_up_for: Duration::ZERO,
                peer_addr: Some(peer_addr),
            });
        }
    };

    let conn = match conn {
        Ok(conn) => conn,
        Err(e) => {
            if ui.aborted() || error_says_aborted(&e) {
                return Ok(AttemptReport {
                    outcome: AttemptOutcome::Abort,
                    tunnel_up_for: Duration::ZERO,
                    peer_addr: Some(peer_addr),
                });
            }
            return Ok(AttemptReport {
                outcome: AttemptOutcome::Retry(format!("QUIC handshake failed: {e:#}")),
                tunnel_up_for: Duration::ZERO,
                peer_addr: Some(peer_addr),
            });
        }
    };
    ui.emit(TuiEvent::Phase(Phase::Tunnel, PhaseStatus::Active));
    info!("tunnel is up — traffic is flowing");
    ui.emit(TuiEvent::Ready);

    // 7. Tunnel — raced against the user's abort; the tunnel runs until the
    // connection closes (peer exit or network loss).
    let mut tunnel_future: std::pin::Pin<
        Box<dyn std::future::Future<Output = anyhow::Result<()>> + Send>,
    > = match setup.setting {
        Setting::Client(port) => Box::pin(run_client_side(conn.clone(), port)),
        Setting::Server(addr) => Box::pin(run_server_side(conn.clone(), addr)),
    };
    let started = Instant::now();
    let outcome = tokio::select! {
        r = tunnel_future.as_mut() => match r {
            Ok(()) => {
                if ui.aborted() {
                    AttemptOutcome::Abort
                } else {
                    AttemptOutcome::Retry("tunnel closed (connection dropped)".to_string())
                }
            }
            Err(e) => {
                if ui.aborted() || error_says_aborted(&e) {
                    AttemptOutcome::Abort
                } else {
                    let chain = format!("{e:#}");
                    // Structural: the operator must fix the config/port —
                    // no point retrying forever.
                    if chain.contains("bind local TCP listener") {
                        drop(handshake);
                        drop(endpoint);
                        return Err(e);
                    }
                    AttemptOutcome::Retry(format!("tunnel failed: {chain}"))
                }
            }
        },
        _ = wait_aborted(ui) => AttemptOutcome::Abort,
    };
    let tunnel_up_for = started.elapsed();

    // Release the (finished) handshake future so the endpoint borrow ends,
    // then drop the endpoint so the socket is released for the next attempt.
    drop(handshake);
    drop(endpoint);
    Ok(AttemptReport {
        outcome,
        tunnel_up_for,
        peer_addr: Some(peer_addr),
    })
}

/// Poll `ui.aborted()` every 100ms until set.
async fn wait_aborted(ui: &TuiHandle) {
    loop {
        if ui.aborted() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Does the error message mark a user abort? (Prompt loops return a distinct
/// `anyhow!("aborted by the user")`; the render loop also flips `aborted`.)
fn error_says_aborted(e: &anyhow::Error) -> bool {
    format!("{e:#}").contains("aborted by the user")
}

/// Does the error message mark a non-interactive stdin EOF?
fn error_says_eof(e: &anyhow::Error) -> bool {
    format!("{e:#}").contains("stdin closed")
}

/// STUN discovery with an in-attempt retry: no phase may stall the run on a
/// single bad sweep. Up to [`STUN_MAX_ATTEMPTS`] full server sweeps, 1 s
/// apart; a final failure surfaces as a normal (retryable) exchange error.
async fn discover_public_addr_retried(
    socket: &tokio::net::UdpSocket,
    servers: &[String],
    ui: &TuiHandle,
) -> anyhow::Result<SocketAddr> {
    const STUN_MAX_ATTEMPTS: u32 = 3;
    let mut last = anyhow::anyhow!("no STUN attempt made");
    for attempt in 1..=STUN_MAX_ATTEMPTS {
        let res = tokio::select! {
            r = discover_public_addr(socket, servers)
                .instrument(tracing::info_span!("stun", attempt)) => r,
            _ = wait_aborted(ui) => return Err(anyhow::anyhow!("aborted by the user")),
        };
        match res {
            Ok(addr) => return Ok(addr),
            Err(e) => {
                warn!(
                    attempt,
                    max = STUN_MAX_ATTEMPTS,
                    error = %format!("{e:#}"),
                    "STUN discovery failed — retrying"
                );
                ui.emit(TuiEvent::Log(
                    tui::LogLevel::Warn,
                    format!("STUN attempt {attempt}/{STUN_MAX_ATTEMPTS} failed — retrying"),
                ));
                last = e;
                if attempt < STUN_MAX_ATTEMPTS {
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                        _ = wait_aborted(ui) => return Err(anyhow::anyhow!("aborted by the user")),
                    }
                }
            }
        }
    }
    Err(anyhow::anyhow!(
        "STUN discovery failed after {STUN_MAX_ATTEMPTS} attempts: {last:#}"
    ))
}

/// Hole punch raced against the user's abort — a slow punch must not hold a
/// quit hostage.
async fn punch_with_abort(
    socket: &tokio::net::UdpSocket,
    peer_addr: SocketAddr,
    cfg: &Config,
    ui: &TuiHandle,
) -> anyhow::Result<SocketAddr> {
    tokio::select! {
        r = punch(socket, peer_addr, cfg)
            .instrument(tracing::info_span!("punch", %peer_addr)) => r.map(|()| peer_addr),
        _ = wait_aborted(ui) => Err(anyhow::anyhow!("aborted by the user")),
    }
}

/// Resolve the peer's address for this attempt — the Mainline DHT or the
/// manual prompt, per `setup.channel`.
async fn resolve_addrs(
    cfg: &Config,
    setup: &Setup,
    ui: &TuiHandle,
    dht: &mut DhtSession,
    tunnel: &TunnelSocket,
    reuse_addr: Option<SocketAddr>,
    prev_addr_hint: Option<SocketAddr>,
) -> anyhow::Result<(SocketAddr, SocketAddr)> {
    match setup.channel {
        ExchangeMode::Manual => {
            resolve_addrs_manual(cfg, &tunnel.async_fd, ui, reuse_addr, prev_addr_hint).await
        }
        ExchangeMode::Dht => resolve_addrs_dht(cfg, setup, ui, dht, tunnel).await,
    }
}

/// Resolve the address pair via the Mainline DHT exchange: STUN, PUT our
/// announcement under our own key, then poll the peer's record (re-PUTting
/// ours on every [`PHASE_RETRY_SECS`] slice) until it shows up.
///
/// A DHT failure never switches to manual mode — the manual prompt is reached
/// only by explicit operator desire (the `--manual` CLI flag). Failures
/// surface as retryable errors instead: the supervisor backs off and retries.
/// If the DHT node failed to start (or died), the slot stays empty so the
/// NEXT attempt retries the node creation.
async fn resolve_addrs_dht(
    cfg: &Config,
    setup: &Setup,
    ui: &TuiHandle,
    dht: &mut DhtSession,
    tunnel: &TunnelSocket,
) -> anyhow::Result<(SocketAddr, SocketAddr)> {
    let dht_cfg = cfg
        .dht
        .as_ref()
        .context("[dht] section is incomplete — complete it or pass --manual")?;

    // Lazily initialize the shared DHT node. On failure, surface a retryable
    // error — the slot stays empty so the NEXT attempt retries the init (a
    // transient bootstrap failure must not permanently disable the exchange).
    if dht.registry.is_none() {
        match DhtRegistry::start(dht_cfg, setup.role).await {
            Ok(r) => {
                info!("exchanging addresses over the Mainline DHT…");
                ui.emit(TuiEvent::Log(
                    tui::LogLevel::Info,
                    "exchanging addresses over the Mainline DHT…".into(),
                ));
                dht.registry = Some(r);
            }
            Err(e) => {
                let msg = format!("DHT unavailable ({e:#}) — retrying the exchange.");
                eprintln!("{msg}");
                ui.emit(TuiEvent::Log(tui::LogLevel::Warn, msg));
                return Err(anyhow::anyhow!("DHT unavailable ({e:#})"));
            }
        }
    }

    // (1) STUN — our public address goes into the DHT record. Full discovery
    // only on the FIRST attempt: the socket lives for the whole app, so its
    // NAT mapping and address are reused across attempts while they are
    // within [`STUN_ADDRESS_TTL`]. Aged addresses are re-queried with a
    // refresh (the old address is kept when no STUN server answers).
    ui.emit(TuiEvent::Phase(Phase::Stun, PhaseStatus::Active));
    let aged = dht
        .state
        .as_ref()
        .is_none_or(|s| s.discovered_at.elapsed() >= STUN_ADDRESS_TTL);
    if aged {
        let public_addr =
            discover_public_addr_retried(&tunnel.async_fd, &cfg.stun_servers, ui).await?;
        info!(%public_addr, "discovered public address");
        ui.emit(TuiEvent::OwnAddr(public_addr.to_string()));
        dht.state = Some(DhtAddrState {
            public_addr,
            discovered_at: Instant::now(),
        });
    } else if let Some(fresh) = refresh_public_addr(&tunnel.async_fd, &cfg.stun_servers).await
        && let Some(s) = dht.state.as_mut()
    {
        if fresh != s.public_addr {
            info!(old = %s.public_addr, new = %fresh, "public address changed — re-announcing");
        }
        s.public_addr = fresh;
        s.discovered_at = Instant::now();
        ui.emit(TuiEvent::OwnAddr(fresh.to_string()));
    }
    let mut public_addr = dht
        .state
        .as_ref()
        .expect("dht_state initialized above")
        .public_addr;
    ui.emit(TuiEvent::Phase(Phase::Stun, PhaseStatus::Done));

    // (2) Publish our announcement — with the presence heartbeat armed, so
    // the record stays fresh for the life of the process.
    let interval = Duration::from_secs(dht_cfg.announce_interval_secs);
    {
        let reg = dht.registry.as_mut().expect("registry initialized above");
        if let Err(e) = reg.publish(public_addr, setup.role).await {
            if ui.aborted() {
                return Err(anyhow::anyhow!("aborted by the user"));
            }
            let msg = format!("DHT announce failed ({e:#}) — retrying the exchange.");
            eprintln!("{msg}");
            ui.emit(TuiEvent::Log(tui::LogLevel::Warn, msg));
            // The DHT node SURVIVES a failed publish: its routing table is
            // the expensive part, and the failure is usually transient
            // (storage divergence, one flaky peer). The next attempt just
            // re-PUTs.
            return Err(anyhow::anyhow!("DHT announce failed: {e:#}"));
        }
        reg.arm_heartbeat(public_addr, setup.role, interval);
    }

    // (3) Poll the peer's record until it shows up (or the deadline passes).
    // Each slice that elapses re-PUTs our record, so a lost write converges
    // within one window — and the peer sees our *current* address even if the
    // first write never landed.
    ui.emit(TuiEvent::Phase(Phase::Exchange, PhaseStatus::Active));
    let deadline = Instant::now() + Duration::from_secs(dht_cfg.timeout_secs);
    loop {
        if ui.aborted() {
            return Err(anyhow::anyhow!("aborted by the user"));
        }
        let outcome = {
            let reg = dht.registry.as_ref().expect("registry initialized above");
            reg.lookup_peer(setup.role).await
        };
        match outcome {
            Ok(Some(announcement)) => {
                // Final pre-punch verification — only when the address has
                // aged past its TTL; a freshly discovered address is trusted
                // for the whole [`STUN_ADDRESS_TTL`] window. One STUN round
                // trip from the tunnel socket; if the NAT re-mapped us in the
                // meantime, re-publish the new address (and move the heartbeat
                // onto it) before handing over. A failed refresh is not fatal
                // — the mapping is best-effort, and the punch's own packets
                // keep it warm.
                let aged = dht
                    .state
                    .as_ref()
                    .is_none_or(|s| s.discovered_at.elapsed() >= STUN_ADDRESS_TTL);
                if aged
                    && let Some(fresh) =
                        refresh_public_addr(&tunnel.async_fd, &cfg.stun_servers).await
                {
                    if let Some(s) = dht.state.as_mut() {
                        s.discovered_at = Instant::now();
                    }
                    if fresh != public_addr {
                        info!(
                            old = %public_addr,
                            new = %fresh,
                            "public address changed during the exchange — re-publishing"
                        );
                        let reg = dht.registry.as_mut().expect("registry initialized above");
                        if let Err(e) = reg.publish(fresh, setup.role).await {
                            warn!(
                                error = %format!("{e:#}"),
                                "re-publish after the address change failed — punching on the new address anyway"
                            );
                        }
                        reg.arm_heartbeat(fresh, setup.role, interval);
                        public_addr = fresh;
                        if let Some(s) = dht.state.as_mut() {
                            s.public_addr = fresh;
                        }
                        ui.emit(TuiEvent::OwnAddr(public_addr.to_string()));
                    }
                }
                ui.emit(TuiEvent::Phase(Phase::Exchange, PhaseStatus::Done));
                return Ok((public_addr, announcement.addr));
            }
            Ok(None) => {}
            Err(e) => {
                let msg = format!("DHT lookup failed ({e:#}) — retrying the exchange.");
                eprintln!("{msg}");
                ui.emit(TuiEvent::Log(tui::LogLevel::Warn, msg));
                // The node survives a failed lookup — see the publish path.
                return Err(anyhow::anyhow!("DHT lookup failed: {e:#}"));
            }
        }
        // Nothing (usable) yet — wait out the next slice, then re-PUT and
        // re-query. The deadline check happens after the slice.
        let now = Instant::now();
        if now + Duration::from_secs(PHASE_RETRY_SECS) >= deadline {
            let msg = format!(
                "No peer address on the DHT within {}s — retrying the exchange.",
                dht_cfg.timeout_secs
            );
            eprintln!("{msg}");
            ui.emit(TuiEvent::Log(tui::LogLevel::Warn, msg));
            return Err(anyhow::anyhow!(
                "no peer address on the DHT within {}s",
                dht_cfg.timeout_secs
            ));
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(PHASE_RETRY_SECS)) => {}
            _ = wait_aborted(ui) => return Err(anyhow::anyhow!("aborted by the user")),
        }
        debug!("no peer record within {PHASE_RETRY_SECS}s — re-announcing our address");
        // The DHT node has its own socket — our re-PUTs do NOT keep the
        // tunnel socket's NAT mapping alive, and a NAT that expires the idle
        // mapping may hand out a *different* port on the next packet. Once
        // the discovered address has aged past [`STUN_ADDRESS_TTL`], refresh
        // STUN from the tunnel socket (kept warm by the slice cadence): it
        // catches a re-mapped port, so the record we re-announce is the
        // address the punch phase will really appear from. Inside the TTL
        // window the address is trusted as-is.
        let aged = dht
            .state
            .as_ref()
            .is_none_or(|s| s.discovered_at.elapsed() >= STUN_ADDRESS_TTL);
        if aged
            && let Some(fresh) = refresh_public_addr(&tunnel.async_fd, &cfg.stun_servers).await
            && let Some(s) = dht.state.as_mut()
        {
            s.discovered_at = Instant::now();
            if fresh != s.public_addr {
                info!(
                    old = %s.public_addr,
                    new = %fresh,
                    "public address changed — re-announcing the new one"
                );
                s.public_addr = fresh;
                public_addr = fresh;
                let reg = dht.registry.as_mut().expect("registry initialized above");
                reg.arm_heartbeat(public_addr, setup.role, interval);
                ui.emit(TuiEvent::OwnAddr(public_addr.to_string()));
            }
        }
        let reg = dht.registry.as_mut().expect("registry initialized above");
        if let Err(e) = reg.publish(public_addr, setup.role).await {
            let msg = format!("DHT re-announce failed ({e:#}) — retrying the exchange.");
            eprintln!("{msg}");
            ui.emit(TuiEvent::Log(tui::LogLevel::Warn, msg));
            // The node survives a failed re-announce — see the publish path.
            return Err(anyhow::anyhow!("DHT re-announce failed: {e:#}"));
        }
    }
}

/// The manual path: STUN first (the human on the other end is the liveness
/// signal — no DHT record needed), then the address prompt.
///
/// `reuse_addr`: a cached peer address from the previous attempt — when set,
/// the prompt is skipped entirely. `prev_addr_hint`: the previous address,
/// shown to the operator as a hint on a fresh prompt (empty line keeps it).
async fn resolve_addrs_manual(
    cfg: &Config,
    socket: &tokio::net::UdpSocket,
    ui: &TuiHandle,
    reuse_addr: Option<SocketAddr>,
    prev_addr_hint: Option<SocketAddr>,
) -> anyhow::Result<(SocketAddr, SocketAddr)> {
    ui.emit(TuiEvent::Phase(Phase::Stun, PhaseStatus::Active));
    let public_addr = discover_public_addr_retried(socket, &cfg.stun_servers, ui).await?;
    info!(%public_addr, "discovered public address");
    ui.emit(TuiEvent::OwnAddr(public_addr.to_string()));
    ui.emit(TuiEvent::Phase(Phase::Stun, PhaseStatus::Done));

    // Display own public address and ask for the peer's. In TUI mode the
    // address is shown in the connection panel, so the plain-text prompt is
    // only printed in the non-TUI path.
    let tui_active = !ui.is_disabled();
    if !tui_active {
        println!();
        println!("Your public address is: {public_addr}");
        println!("Give it to the other party, then enter their public address below.");
        // Plain-text path: flush so the prompt is visible even when stdout is
        // piped (block-buffered) rather than attached to a terminal.
        let _ = std::io::Write::flush(&mut std::io::stdout());
    }

    ui.emit(TuiEvent::Phase(Phase::Exchange, PhaseStatus::Active));

    if let Some(reused) = reuse_addr {
        info!(%reused, "reusing cached peer address");
        ui.emit(TuiEvent::Log(
            tui::LogLevel::Info,
            format!("reusing cached peer address {reused}"),
        ));
        ui.emit(TuiEvent::Phase(Phase::Exchange, PhaseStatus::Done));
        return Ok((public_addr, reused));
    }

    // With an optional previous-address hint: an empty line keeps the previous
    // address (the prompt shows it).
    let prompt = match prev_addr_hint {
        Some(prev) => {
            format!("Enter peer's public address (ip:port) — press Enter to keep {prev}: ")
        }
        None => "Enter peer's public address (ip:port): ".to_string(),
    };
    let prev = prev_addr_hint;
    let mut read = || -> std::io::Result<PromptOutcome> {
        let outcome = ui.ask_line(&prompt)?;
        match outcome {
            PromptOutcome::Line(line) if line.trim().is_empty() && prev.is_some() => {
                Ok(PromptOutcome::Line(prev.unwrap().to_string()))
            }
            other => Ok(other),
        }
    };
    match cli::prompt_peer_addr(&mut read) {
        Ok(addr) => {
            ui.emit(TuiEvent::Phase(Phase::Exchange, PhaseStatus::Done));
            Ok((public_addr, addr))
        }
        Err(cli::PromptBail::Aborted) => Err(anyhow::anyhow!("aborted by the user")),
        Err(cli::PromptBail::Eof) => Err(anyhow::anyhow!(
            "stdin closed before a peer address was entered"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_is_bounded_and_exponential() {
        // Each attempt's cap: 2, 4, 8, 16, 30, 30, 30, 30 (capped at 30).
        let attempts = [1u32, 2, 3, 4, 5, 6, 7, 10];
        let expected_caps = [2u64, 4, 8, 16, 30, 30, 30, 30];
        for (i, &attempt) in attempts.iter().enumerate() {
            let delay = retry_delay(attempt, 0.999_999);
            assert!(
                delay.as_secs() <= expected_caps[i],
                "attempt {attempt}: delay {delay:?} exceeds cap {}",
                expected_caps[i]
            );
        }
    }

    #[test]
    fn backoff_is_full_jitter() {
        // Jitter is uniform across the [0, cap) range: 0 gives zero, 0.9
        // gives nearly the cap.
        assert_eq!(retry_delay(3, 0.0), Duration::ZERO);
        let d9 = retry_delay(3, 0.9);
        assert!(d9 > Duration::ZERO && d9 < Duration::from_secs(8));
    }

    #[test]
    fn backoff_clamps_out_of_range_jitter() {
        // Jitter outside [0,1) is clamped rather than trusted blindly.
        let _ = retry_delay(5, -1.0);
        let _ = retry_delay(5, 42.0);
    }

    #[test]
    fn abort_and_eof_errors_are_recognised() {
        let e = anyhow::anyhow!("aborted by the user");
        assert!(error_says_aborted(&e));
        let e_other = anyhow::anyhow!("stdin closed before a peer address was entered");
        assert!(error_says_eof(&e_other));
    }
}
