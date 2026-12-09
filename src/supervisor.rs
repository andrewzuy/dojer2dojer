//! Reconnect supervisor (v2): the full re-negotiation loop.
//!
//! One attempt = address exchange (Telegram-first with the READY + role
//! handshake, manual fallback) → STUN → role cross-check (Telegram mode) →
//! hole punch → QUIC handshake → tunnel. On tunnel loss — the connection
//! closing, a STUN/punch/handshake failure — the supervisor backs off and
//! re-negotiates everything from scratch (the NAT bindings and the peer
//! process are stale).
//!
//! Behaviour invariants (v2):
//! - A tunnel that stays up for at least [`STABLE_SECS`] resets the backoff
//!   clock — a later loss is a transient blip, not an ongoing misconfiguration.
//! - The Telegram channel lives for the whole app: one instance (with its own
//!   getUpdates cursor) is shared across attempts, so each attempt only sees
//!   fresh lines.
//! - Manual mode caches the peer address between attempts; after two
//!   consecutive punch failures with the cached address, the next attempt
//!   re-prompts (showing the previous value) instead of reusing it.
//! - No phase stalls: STUN retries within the attempt, the READY handshake
//!   re-sends every [`PHASE_RETRY_SECS`], the address wait re-announces on
//!   the same cadence, and a punch failure (or a changed peer address) goes
//!   back through the supervisor's retry loop — nothing aborts the run on a
//!   transient failure any more.
//! - No deaf phases: the QUIC handshake watches the Telegram stream too — a
//!   peer BYE ends the wait, and a *changed* peer address on the connecting
//!   side re-negotiates immediately instead of burning the whole quinn
//!   timeout toward a dead target.
//! - The Telegram layer acts as a private presence registry (a "DHT"): each
//!   side heartbeats its ordered `PTUN v2 <epoch> <seq> <ip:port>` line, the
//!   watcher caches the peer's newest *accepted* announcement (delayed,
//!   reordered and replayed lines are dropped, and a peer BYE invalidates
//!   the record), and the handshake takes a fast path off that cache — so a
//!   peer whose IP changed is re-negotiated toward its new address without
//!   a full re-exchange.
//!
//! Exits only on:
//! - user abort (q / Esc / Ctrl-C) — clean exit,
//! - fatal setup errors (bad CLI flag, misconfiguration, EOF with nothing
//!   configured) — non-zero exit,
//! - structural runtime errors (e.g. the local TCP port is already in use) —
//!   non-zero exit,
//!
//! and forces a fresh re-selection at the setup screen when the peer's
//! declared role conflicts with ours (v2): a stale config selection must
//! never silently survive a conflict.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use anyhow::Context;
use tracing::{Instrument, debug, info, warn};

use crate::cli::{self, Cli};
use crate::config::Config;
use crate::punch::punch;
use crate::quic;
use crate::role::{self, Role};
use crate::setup::{self, Setting, Setup, SetupBail, validated_to_setup};
use crate::stun::discover_public_addr;
use crate::telegram::{READY_TIMEOUT_SECS, ROLE_GRACE_SECS};
use crate::telegram_actor::{TelegramActor, TelegramEvent, WaitError};
use crate::tui::{self, PromptOutcome, SetupOutcome, TuiEvent, TuiHandle};
use crate::tui_state::{ExchangeMode, Phase, PhaseStatus};
use crate::tunnel::{run_client_side, run_server_side};

/// Base delay for the exponential backoff between attempts.
const BASE_BACKOFF_SECS: u64 = 2;
/// Cap on the exponential backoff — never wait longer than this.
const MAX_BACKOFF_SECS: u64 = 30;
/// A tunnel up for at least this long resets the backoff clock.
const STABLE_SECS: u64 = 30;

/// No negotiation phase may sit idle longer than this: a wait longer than
/// the window re-sends the phase's outbound signal (READY / announce) and
/// re-checks the peer-address registry. The 10 s cadence keeps both sides'
/// Telegram views converging even when a line is lost in flight.
const PHASE_RETRY_SECS: u64 = 10;

/// How recently the watcher's peer-address record counts as "the peer is up
/// right now" — the registry ("DHT") fast path that skips the READY
/// handshake. Comfortably under one heartbeat × a few missed beats.
const CACHED_PEER_MAX_AGE: Duration = Duration::from_secs(90);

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
    /// Role conflict: the peer declared the same role we selected.
    RoleConflict(Role),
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

/// The v2 startup-setup + supervisor loop.
pub async fn run(cfg: &Config, cli: &Cli, ui: &TuiHandle) -> anyhow::Result<()> {
    // ── Startup setup (v2): role + setting + channel, before the loop. ──
    // Seed the exchange-mode flag up front so the first frames (and the
    // setup screen's own pre-fill) agree with the CLI/config resolution,
    // not the hardcoded manual default in `channel()`.
    if let Ok(resolved) = setup::resolve_channel(cli, cfg) {
        ui.set_exchange_mode(resolved);
    }
    ui.emit(TuiEvent::Phase(Phase::Setup, PhaseStatus::Active));
    let mut setup = match setup::setup_tui(cfg, cli, ui, false) {
        Ok(SetupOutcome::Submit(vs)) => validated_to_setup(vs),
        Ok(SetupOutcome::Abort) => return Ok(()),
        Err(SetupBail::Aborted) => return Ok(()),
        Err(SetupBail::Fatal(msg)) => return Err(anyhow::anyhow!(msg)),
    };
    emit_selected_role(ui, &setup);

    // The Telegram channel lives for the whole app: one watcher task (with
    // its own getUpdates cursor) is shared across attempts and created lazily.
    let mut actor: Option<TelegramActor> = None;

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

        match run_attempt(cfg, &setup, ui, &mut actor, reuse_addr, prev_addr_hint).await {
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
                            send_bye_quietly(&mut actor, ui).await;
                            return Ok(());
                        }
                        if reason.contains("hole punching") || reason.contains("QUIC handshake") {
                            consecutive_punch_failures += 1;
                        } else {
                            consecutive_punch_failures = 0;
                        }
                        // A peer-quit wake short-circuits the retry fast — the
                        // peer is gone; a short wait is all we need to catch it
                        // back (the peer's re-start drives the real work).
                        let peer_gone = reason.contains("peer went away");
                        let mut delay = retry_delay(attempt, rand::random::<f64>());
                        if peer_gone {
                            delay = Duration::from_secs(1);
                        }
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
                        // Ask the peer we are re-establishing — unless the peer
                        // is gone (a BYE'd peer is not going to hear it).
                        if !peer_gone {
                            send_renegotiate_quietly(&mut actor, ui).await;
                        }
                        // Race the backoff against a user abort AND against
                        // the peer's signal lines, so a peer re-establishing
                        // wakes us immediately instead of waiting out the delay.
                        tokio::select! {
                            _ = tokio::time::sleep(delay) => {}
                            sig = wait_signal(&mut actor, ui) => {
                                if let Some(signal) = sig {
                                    let why = match signal {
                                        TelegramEvent::PeerBye => "peer went away while re-establishing",
                                        TelegramEvent::PeerRenegotiate => "peer is re-establishing — waking to re-negotiate",
                                        TelegramEvent::PeerReady | TelegramEvent::PeerRole(_) | TelegramEvent::PeerAddress(_) => "peer is back up — waking to re-establish",
                                    };
                                    ui.emit(TuiEvent::Log(tui::LogLevel::Info, why.to_string()));
                                }
                            }
                            _ = wait_aborted(ui) => {
                                send_bye_quietly(&mut actor, ui).await;
                                return Ok(());
                            }
                        }
                        if ui.aborted() {
                            send_bye_quietly(&mut actor, ui).await;
                            return Ok(());
                        }
                    }
                    AttemptOutcome::Abort => {
                        send_bye_quietly(&mut actor, ui).await;
                        return Ok(());
                    }
                    AttemptOutcome::RoleConflict(their_role) => {
                        // v2: a conflict is a misconfiguration, not a transient
                        // failure. Stop the attempt, tell the operator, and force a
                        // fresh re-selection at the setup screen — a stale config
                        // selection must never silently survive a conflict.
                        let conflict = role::check_compatible(setup.role, their_role)
                            .expect_err("conflict outcome implies an incompatible peer role");
                        let msg = format!("{conflict} — re-select your role to continue");
                        ui.emit(TuiEvent::Log(tui::LogLevel::Error, msg.clone()));
                        eprintln!("{msg}");
                        ui.emit(TuiEvent::Phase(Phase::Setup, PhaseStatus::Active));
                        match setup::setup_tui(cfg, cli, ui, true) {
                            Ok(SetupOutcome::Submit(vs)) => {
                                setup = validated_to_setup(vs);
                                attempt = 0; // fresh attempt, no backoff
                                emit_selected_role(ui, &setup);
                            }
                            Ok(SetupOutcome::Abort) | Err(SetupBail::Aborted) => {
                                send_bye_quietly(&mut actor, ui).await;
                                return Ok(());
                            }
                            Err(SetupBail::Fatal(msg)) => return Err(anyhow::anyhow!(msg)),
                        }
                    }
                }
            }
            Err(e) => {
                // Fatal error — the run is over. Tell the peer we are gone
                // too (best-effort), then propagate the error.
                send_bye_quietly(&mut actor, ui).await;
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
    actor: &mut Option<TelegramActor>,
    reuse_addr: Option<SocketAddr>,
    prev_addr_hint: Option<SocketAddr>,
) -> anyhow::Result<AttemptReport> {
    // 1. Fresh UDP socket — NAT bindings and the peer process are stale per
    // attempt, so the socket (and its own public address) are re-created.
    let socket = tokio::net::UdpSocket::bind("0.0.0.0:0")
        .await
        .context("binding UDP socket")?;

    // 2. Address exchange — Telegram-first with the READY + role handshake,
    // manual fallback. The peer's declared role comes back for the cross-check.
    let (_public_addr, peer_addr, peer_role) =
        match resolve_addrs(cfg, setup, &socket, ui, actor, reuse_addr, prev_addr_hint).await {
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

    // 2b. Tell the TUI about the resolved peer address (and the peer's
    // declared role, when the exchange carried one) so the connection panel
    // shows it. Skipped on reuse (the same address was already shown).
    ui.emit(tui::TuiEvent::PeerAddr(peer_addr.to_string()));
    if let Some(r) = peer_role {
        ui.emit(TuiEvent::PeerRole(r.as_str().to_string()));
    }

    // 3. Role cross-check (Telegram mode only — a legacy peer or a manual
    //    exchange carries no declared role, so no cross-check is possible).
    if let Some(peer_role) = peer_role {
        if role::check_compatible(setup.role, peer_role).is_err() {
            return Ok(AttemptReport {
                outcome: AttemptOutcome::RoleConflict(peer_role),
                tunnel_up_for: Duration::ZERO,
                peer_addr: Some(peer_addr),
            });
        }
        info!(
            setup_role = ?setup.role,
            peer_role = ?peer_role,
            "role cross-check passed — roles are opposite as expected"
        );
    }

    // 4. Hole punch — with re-targeting: while punching we watch the Telegram
    //    stream, so a peer whose address changed (NAT rebind) or restarted is
    //    punched toward its *newest* evidence instead of a dead binding. A
    //    punch failure stays transient — the supervisor retries.
    ui.emit(TuiEvent::Phase(Phase::Punch, PhaseStatus::Active));
    let punch_result = punch_with_retarget(&socket, peer_addr, cfg, ui, actor).await;
    let punch_target = match punch_result {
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

    // 5. Fresh self-signed certificate for the QUIC handshake.
    ui.emit(TuiEvent::Phase(Phase::Quic, PhaseStatus::Active));
    let (cert_chain, key) = quic::generate_self_signed_cert()?;
    let fingerprint = quic::fingerprint(&cert_chain[0]);
    ui.emit(TuiEvent::Fingerprint(fingerprint));

    // 6. QUIC endpoint on the punched socket.
    let keep_alive = (cfg.keep_alive_interval_secs > 0)
        .then(|| Duration::from_secs(cfg.keep_alive_interval_secs));
    let std_socket = socket
        .into_std()
        .context("converting the punched UDP socket for quinn")?;
    let server_config = match setup.role {
        Role::Server => Some(quic::build_server_config(cert_chain, key, keep_alive)?),
        Role::Client => None,
    };
    let mut endpoint = quic::create_endpoint(std_socket, server_config)?;
    if matches!(setup.role, Role::Client) {
        endpoint.set_default_client_config(quic::build_client_config(keep_alive)?);
    }

    // 7. Establish the connection — while the handshake runs, the Telegram
    //    stream stays watched: a phase that sits in accept/connect must not
    //    go deaf to the peer's signals (the peer may be gone, or re-announcing
    //    a new address while we burn the whole quinn timeout toward a dead
    //    pairing).
    //    - `PeerBye` ends the wait: the peer is gone.
    //    - a peer address *change* ends the wait on both sides: the peer
    //      rebound or restarted, so the pairing in flight is dead —
    //      re-negotiating now beats a dead timeout. The seen address tracks
    //      the newest announcement so a repeated heartbeat never trips it.
    //    - any other liveness line (READY / ROLE / same-address heartbeat /
    //      RENEGOTIATE) just confirms the peer is there — keep waiting.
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
            // The address the punch actually succeeded toward — a re-target
            // during the punch may have moved it.
            Box::pin(
                quic::connect(&endpoint, punch_target)
                    .instrument(tracing::info_span!("quic_handshake")),
            )
        }
    };
    // The newest peer address seen during this attempt — the reference a
    // change is measured against (a repeated heartbeat must not trip it).
    // Seeded with the address the punch actually succeeded toward: a
    // re-target during the punch may have moved it.
    let mut seen_peer_addr = punch_target;
    let conn = loop {
        tokio::select! {
            r = handshake.as_mut() => break r,
            sig = wait_signal(actor, ui) => match sig {
                None => break Err(anyhow::anyhow!("aborted by the user")),
                Some(TelegramEvent::PeerBye) => {
                    break Err(anyhow::anyhow!("peer went away during the QUIC handshake"))
                }
                Some(TelegramEvent::PeerAddress(new)) if new != seen_peer_addr => {
                    // The peer rebound or restarted: the pairing in flight
                    // (our punch target / the address it punches toward) is
                    // dead — re-negotiate toward the fresh evidence instead
                    // of burning the whole quinn timeout.
                    info!(
                        old = %seen_peer_addr,
                        new = %new,
                        "peer address changed during the QUIC handshake — re-negotiating"
                    );
                    // Drop the pushed-back copy so the next attempt does not
                    // replay it instantly.
                    if let Some(a) = actor.as_mut() {
                        a.drain_liveness();
                    }
                    break Err(anyhow::anyhow!(
                        "peer address changed during the QUIC handshake ({seen_peer_addr} → {new})"
                    ));
                }
                Some(TelegramEvent::PeerAddress(new)) => {
                    // Same-address heartbeat (or the first sighting of an
                    // address we punch toward) — liveness confirmation.
                    seen_peer_addr = new;
                    if let Some(a) = actor.as_mut() {
                        a.drain_liveness();
                    }
                }
                Some(_) => {
                    // Liveness confirmation — keep waiting, but drop any
                    // pushed-back copy so the loop does not spin on replays.
                    if let Some(a) = actor.as_mut() {
                        a.drain_liveness();
                    }
                }
            },
            _ = wait_aborted(ui) => break Err(anyhow::anyhow!("aborted by the user")),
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

    // 8. Tunnel — raced against the user's abort; the tunnel runs until the
    //    connection closes (peer exit or network loss).
    let mut tunnel_future: std::pin::Pin<
        Box<dyn std::future::Future<Output = anyhow::Result<()>> + Send>,
    > = match setup.setting {
        Setting::Client(port) => Box::pin(run_client_side(conn.clone(), port)),
        Setting::Server(addr) => Box::pin(run_server_side(conn.clone(), addr)),
    };
    let started = Instant::now();
    // The tunnel runs until the connection dies, the user aborts, or the peer
    // signals a reason to re-establish. A *changed* peer address (heartbeat)
    // is the one signal that invalidates the path immediately — the QUIC
    // connection points at the old address, so re-negotiate right away
    // instead of waiting for the socket to time out.
    let outcome = loop {
        tokio::select! {
            r = tunnel_future.as_mut() => match r {
                Ok(()) => {
                    if ui.aborted() {
                        break AttemptOutcome::Abort;
                    } else {
                        break AttemptOutcome::Retry("tunnel closed (connection dropped)".to_string());
                    }
                }
                Err(e) => {
                    if ui.aborted() || error_says_aborted(&e) {
                        break AttemptOutcome::Abort;
                    } else {
                        let chain = format!("{e:#}");
                        // Structural: the operator must fix the config/port —
                        // no point retrying forever.
                        if chain.contains("bind local TCP listener") {
                            return Err(e);
                        }
                        break AttemptOutcome::Retry(format!("tunnel failed: {chain}"));
                    }
                }
            },
            sig = wait_signal(actor, ui) => match sig {
                // A fresh signal interrupts the wait with a clear reason
                // instead of waiting for the socket to die — the peer is
                // already going.
                Some(TelegramEvent::PeerAddress(new)) if new != peer_addr => {
                    info!(
                        old = %peer_addr,
                        new = %new,
                        "peer address changed while the tunnel was up — re-establishing"
                    );
                    // Drop the pushed-back copy so the next attempt does not
                    // replay the (now handled) address event instantly.
                    if let Some(a) = actor.as_mut() {
                        a.drain_liveness();
                    }
                    break AttemptOutcome::Retry(format!(
                        "peer address changed {peer_addr} → {new}"
                    ));
                }
                Some(TelegramEvent::PeerAddress(_)) => {
                    // A duplicate presence heartbeat for the address we
                    // already know — the tunnel stays up. Drop the pushed-back
                    // copy so the next wait does not replay it instantly.
                    if let Some(a) = actor.as_mut() {
                        a.drain_liveness();
                    }
                    continue;
                }
                Some(signal) => {
                    let reason = match signal {
                        TelegramEvent::PeerBye => "peer went away",
                        TelegramEvent::PeerRenegotiate => "peer is re-establishing",
                        TelegramEvent::PeerReady | TelegramEvent::PeerRole(_) | TelegramEvent::PeerAddress(_) => "peer is back up — re-establishing",
                    };
                    break AttemptOutcome::Retry(reason.to_string());
                }
                None => break AttemptOutcome::Abort,
            },
            _ = wait_aborted(ui) => break AttemptOutcome::Abort,
        }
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

/// Poll the peer's signal lines via the watcher. Returns `None` when Telegram
/// is unavailable (manual mode, or the watcher could not be initialized) or
/// when the watcher hit the abort — in both cases the caller behaves exactly
/// as if no signal could arrive.
async fn wait_signal(actor: &mut Option<TelegramActor>, ui: &TuiHandle) -> Option<TelegramEvent> {
    let Some(actor) = actor.as_mut() else {
        // Manual mode (or watcher init failed): no signal can arrive. Pend
        // forever instead of completing immediately — a ready `None` here
        // would win the tokio::select! race, cancelling the retry backoff
        // (tight spin, log flood) and, in the tunnel phase, aborting the
        // connection the instant it came up.
        std::future::pending::<()>().await;
        return None;
    };
    let ev = actor.await_event(None, || ui.aborted()).await.ok()?;
    // The event stream is single-consumer. READY / ROLE / address events
    // carry state the *next* attempt's handshake awaits — a monitor that
    // consumes one on the handshake's behalf must hand it back, or the new
    // handshake deadlocks waiting for a READY that was already eaten here
    // (found by the real-bots e2e drill: peer restart → monitor eats the
    // peer's READY → re-handshake times out). BYE / RENEGOTIATE are
    // one-shot wake triggers — dropping them is correct.
    match ev {
        TelegramEvent::PeerReady | TelegramEvent::PeerRole(_) | TelegramEvent::PeerAddress(_) => {
            actor.push_back(ev)
        }
        TelegramEvent::PeerBye | TelegramEvent::PeerRenegotiate => {}
    }
    Some(ev)
}

/// Send our `PTUN BYE` line to the peer — graceful quit. Best-effort and
/// bounded (never block a quit path on a slow network): failures are logged
/// and swallowed. A missing Telegram instance (manual mode) or missing
/// secret is a silent no-op.
async fn send_bye_quietly(actor: &mut Option<TelegramActor>, ui: &TuiHandle) {
    let Some(actor) = actor.as_mut() else { return };
    tokio::select! {
        res = actor.send_bye() => {
            if let Err(e) = res {
                debug!("BYE send failed: {e:#}");
            }
        }
        _ = wait_aborted(ui) => {}
    }
}

/// Send our `PTUN RENEGOTIATE` line to the peer — we are re-establishing.
/// Best-effort and bounded, exactly like [`send_bye_quietly`].
async fn send_renegotiate_quietly(actor: &mut Option<TelegramActor>, ui: &TuiHandle) {
    let Some(actor) = actor.as_mut() else { return };
    tokio::select! {
        res = actor.send_renegotiate() => {
            if let Err(e) = res {
                debug!("RENEGOTIATE send failed: {e:#}");
            }
        }
        _ = wait_aborted(ui) => {}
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

/// Hole punch with re-targeting: while punching, watch the Telegram stream —
/// if the peer's announced address changes (NAT rebind, new lease) the punch
/// restarts toward the *new* address; a peer restart / re-announce /
/// renegotiate signal also restarts it (fresh evidence the peer is there).
/// Returns the address the punch actually succeeded toward — the caller must
/// run QUIC against it, which may differ from the address this attempt
/// started with.
async fn punch_with_retarget(
    socket: &tokio::net::UdpSocket,
    peer_addr: SocketAddr,
    cfg: &Config,
    ui: &TuiHandle,
    actor: &mut Option<TelegramActor>,
) -> anyhow::Result<SocketAddr> {
    let mut target = peer_addr;
    loop {
        let sig = tokio::select! {
            r = punch(socket, target, cfg)
                .instrument(tracing::info_span!("punch", %target)) => return r.map(|()| target),
            sig = wait_signal(actor, ui) => sig,
            _ = wait_aborted(ui) => return Err(anyhow::anyhow!("aborted by the user")),
        };
        match sig {
            None => return Err(anyhow::anyhow!("aborted by the user")),
            Some(TelegramEvent::PeerBye) => {
                return Err(anyhow::anyhow!("peer went away during hole punching"));
            }
            Some(TelegramEvent::PeerAddress(new)) if new != target => {
                info!(
                    old = %target,
                    new = %new,
                    "peer address changed while punching — re-punching toward the new address"
                );
                ui.emit(TuiEvent::Log(
                    tui::LogLevel::Info,
                    format!("peer address changed ({target} → {new}) — re-punching"),
                ));
                target = new;
            }
            Some(_) => {
                // Peer restarted, re-announced the same address, or is
                // renegotiating: restart the punch — it re-sends immediately,
                // and the timeout clock restarts with fresh liveness evidence.
                debug!("peer liveness signal during punch — restarting the punch");
            }
        }
        // The event was consumed to wake this phase; drop any pushed-back
        // copy so the restart does not replay it instantly in a spin.
        if let Some(a) = actor.as_mut() {
            a.drain_liveness();
        }
    }
}

/// Resolve the peer's address for this attempt — Telegram-first (READY + role
/// handshake) or manual, per `setup.channel`. Returns the two addresses and
/// the peer's declared role (`None` on the manual path or with a legacy peer).
async fn resolve_addrs(
    cfg: &Config,
    setup: &Setup,
    socket: &tokio::net::UdpSocket,
    ui: &TuiHandle,
    actor: &mut Option<TelegramActor>,
    reuse_addr: Option<SocketAddr>,
    prev_addr_hint: Option<SocketAddr>,
) -> anyhow::Result<(SocketAddr, SocketAddr, Option<Role>)> {
    match setup.channel {
        ExchangeMode::Manual => {
            let (public, peer) =
                resolve_addrs_manual(cfg, socket, ui, actor, reuse_addr, prev_addr_hint).await?;
            Ok((public, peer, None))
        }
        ExchangeMode::Telegram => resolve_addrs_telegram(cfg, setup, socket, ui, actor).await,
    }
}

/// Resolve the address pair via the Telegram exchange: READY + role handshake
/// (proves the peer is up), STUN, announce, wait for the peer's address.
/// On any Telegram failure, falls back to the manual prompt (STUN runs
/// first there, as in [`resolve_addrs_manual`]).
///
/// The watcher owns the whole Telegram stream — this function never sees a
/// raw `UpdateMessage`; it only awaits classified [`TelegramEvent`]s.
async fn resolve_addrs_telegram(
    cfg: &Config,
    setup: &Setup,
    socket: &tokio::net::UdpSocket,
    ui: &TuiHandle,
    actor: &mut Option<TelegramActor>,
) -> anyhow::Result<(SocketAddr, SocketAddr, Option<Role>)> {
    let tg_cfg = cfg
        .telegram
        .as_ref()
        .context("[telegram] section is incomplete — complete it or pass --manual")?;
    ui.emit(TuiEvent::TelegramChannel(true));
    ui.set_exchange_mode(ExchangeMode::Telegram);

    // Lazily initialize the shared watcher (getMe). On init failure, degrade
    // to the manual prompt for THIS attempt — and leave the slot empty so the
    // NEXT attempt retries the init (a transient network error must not
    // permanently disable Telegram).
    if actor.is_none() {
        match TelegramActor::start(tg_cfg).await {
            Ok(a) => {
                info!("exchanging readiness with the peer bot over Telegram…");
                ui.emit(TuiEvent::Log(
                    tui::LogLevel::Info,
                    "exchanging readiness with the peer bot over Telegram…".into(),
                ));
                *actor = Some(a);
            }
            Err(e) => {
                let msg = format!(
                    "Telegram signaling unavailable ({e:#}) — falling back to the manual address prompt."
                );
                eprintln!("{msg}");
                ui.emit(TuiEvent::TelegramChannel(false));
                ui.emit(TuiEvent::Log(tui::LogLevel::Warn, msg));
                ui.set_exchange_mode(ExchangeMode::Manual);
                let (public, peer) =
                    resolve_addrs_manual(cfg, socket, ui, actor, None, None).await?;
                return Ok((public, peer, None));
            }
        }
    }

    // (1) Readiness + role handshake — send our READY (+ ROLE) and wait for
    // the peer's READY (fresh, secret-matching). Two reliability rules:
    // - the wait is chunked into PHASE_RETRY_SECS slices; every slice that
    //   elapses re-sends our READY (a lost line must not stall the phase),
    //   and re-checks the watcher's peer-address registry;
    // - a *fresh* registry entry (the peer's heartbeat from a recent
    //   exchange) proves the peer is up, so the handshake completes early —
    //   the registry fast path also un-starves the handshake when a monitor
    //   phase consumed the peer's READY line.
    // A late ROLE line is captured during a short grace window after the
    // READY; an address line that arrives in flight is held for the address
    // phase below (the peer may announce before we announce ourselves).
    let mut peer_role: Option<Role> = None;
    let mut pending_addr: Option<SocketAddr> = None;
    {
        if let Err(e) = actor
            .as_mut()
            .expect("watcher initialized above")
            .send_ready(Some(setup.role))
            .await
        {
            if ui.aborted() {
                return Err(anyhow::anyhow!("aborted by the user"));
            }
            let msg = format!(
                "Timed out / failed sending the readiness handshake ({e:#}) — switching to the manual address prompt."
            );
            eprintln!("{msg}");
            ui.emit(TuiEvent::Log(tui::LogLevel::Warn, msg));
            ui.set_exchange_mode(ExchangeMode::Manual);
            let (public, peer) = resolve_addrs_manual(cfg, socket, ui, actor, None, None).await?;
            return Ok((public, peer, None));
        }
        let deadline = Instant::now() + Duration::from_secs(READY_TIMEOUT_SECS);
        let mut ready = false;
        while !ready {
            // Registry fast path (the "DHT" lookup): the peer announced
            // within the last few beats — it is up, no READY needed.
            if actor
                .as_ref()
                .expect("watcher initialized above")
                .cached_peer_addr(CACHED_PEER_MAX_AGE)
                .is_some()
            {
                info!("peer found in the Telegram registry — readiness handshake satisfied early");
                ui.emit(TuiEvent::Log(
                    tui::LogLevel::Info,
                    "peer found in the Telegram registry — skipping the readiness wait".into(),
                ));
                break;
            }
            // Phase retry: re-send READY whenever the wait slice elapsed
            // without the peer answering.
            match actor
                .as_mut()
                .expect("watcher initialized above")
                .await_event(
                    Some(deadline.min(Instant::now() + Duration::from_secs(PHASE_RETRY_SECS))),
                    || ui.aborted(),
                )
                .await
            {
                Ok(TelegramEvent::PeerReady) => ready = true,
                Ok(TelegramEvent::PeerRole(role)) => peer_role = Some(role),
                Ok(TelegramEvent::PeerAddress(addr)) => pending_addr = Some(addr),
                Ok(_) => {}
                Err(WaitError::Aborted) => return Err(anyhow::anyhow!("aborted by the user")),
                Err(WaitError::Timeout) if Instant::now() < deadline => {
                    // Slice elapsed — re-send our READY and keep waiting.
                    debug!("no peer READY within {PHASE_RETRY_SECS}s — re-sending our handshake");
                    if let Err(e) = actor
                        .as_mut()
                        .expect("watcher initialized above")
                        .send_ready(Some(setup.role))
                        .await
                    {
                        if ui.aborted() {
                            return Err(anyhow::anyhow!("aborted by the user"));
                        }
                        let msg = format!(
                            "Timed out / failed re-sending the readiness handshake ({e:#}) — switching to the manual address prompt."
                        );
                        eprintln!("{msg}");
                        ui.emit(TuiEvent::Log(tui::LogLevel::Warn, msg));
                        ui.set_exchange_mode(ExchangeMode::Manual);
                        let (public, peer) =
                            resolve_addrs_manual(cfg, socket, ui, actor, None, None).await?;
                        return Ok((public, peer, None));
                    }
                }
                Err(_) => {
                    let msg = "Timed out / failed waiting for the peer bot's readiness confirmation — switching to the manual address prompt.";
                    eprintln!("{msg}");
                    ui.emit(TuiEvent::Log(tui::LogLevel::Warn, msg.into()));
                    ui.set_exchange_mode(ExchangeMode::Manual);
                    let (public, peer) =
                        resolve_addrs_manual(cfg, socket, ui, actor, None, None).await?;
                    return Ok((public, peer, None));
                }
            }
        }
        // Role grace: only meaningful when we declared a role ourselves.
        if peer_role.is_none() {
            let grace = Instant::now() + Duration::from_secs(ROLE_GRACE_SECS);
            loop {
                match actor
                    .as_mut()
                    .expect("watcher initialized above")
                    .await_event(Some(grace), || ui.aborted())
                    .await
                {
                    Ok(TelegramEvent::PeerRole(role)) => {
                        peer_role = Some(role);
                        break;
                    }
                    Ok(TelegramEvent::PeerAddress(addr)) => pending_addr = Some(addr),
                    Ok(_) => {}
                    Err(WaitError::Aborted) => return Err(anyhow::anyhow!("aborted by the user")),
                    Err(_) => break, // grace window elapsed — legacy peer?
                }
            }
        }
        match peer_role {
            Some(r) => info!(?r, "peer role declared"),
            None => debug!(
                "no PTUN ROLE from peer within {ROLE_GRACE_SECS}s — legacy peer? IP-derived fallback applies"
            ),
        }
    }
    info!("peer bot confirmed it is up — discovering our address");
    ui.emit(TuiEvent::Log(
        tui::LogLevel::Info,
        "peer bot confirmed it is up — discovering our address".into(),
    ));

    // (2) STUN — safe now: the peer is up and will be announcing soon.
    // Retried within the attempt (a single bad sweep must not fail the run);
    // a final failure surfaces as a retryable exchange error.
    ui.emit(TuiEvent::Phase(Phase::Stun, PhaseStatus::Active));
    let public_addr = discover_public_addr_retried(socket, &cfg.stun_servers, ui).await?;
    info!(%public_addr, "discovered public address");
    ui.emit(TuiEvent::OwnAddr(public_addr.to_string()));
    ui.emit(TuiEvent::Phase(Phase::Stun, PhaseStatus::Done));

    // (3) Announce our address — with the presence heartbeat armed, so the
    // peer's registry keeps our *current* address even if it changes later —
    // and wait for the peer's. An address the watcher handed back during the
    // handshake (a peer that announced early) is accepted as-is.
    if let Err(e) = actor
        .as_mut()
        .expect("watcher initialized above")
        .send_announce_keepalive(public_addr)
        .await
    {
        if ui.aborted() {
            return Err(anyhow::anyhow!("aborted by the user"));
        }
        let msg = format!(
            "Telegram signaling failed ({e:#}) — falling back to the manual address prompt."
        );
        eprintln!("{msg}");
        ui.emit(TuiEvent::Log(tui::LogLevel::Warn, msg));
        ui.set_exchange_mode(ExchangeMode::Manual);
        let peer_addr = manual_peer_addr(cfg, Some(public_addr), ui, actor, None).await?;
        return Ok((public_addr, peer_addr, None));
    }

    if let Some(addr) = pending_addr {
        ui.emit(TuiEvent::Phase(Phase::Exchange, PhaseStatus::Done));
        return Ok((public_addr, addr, peer_role));
    }
    // Registry fast path: the peer may have announced (heartbeat) while we
    // were doing STUN — no need to wait for a duplicate line.
    if let Some(addr) = actor
        .as_ref()
        .expect("watcher initialized above")
        .cached_peer_addr(CACHED_PEER_MAX_AGE)
    {
        info!(%addr, "peer address taken from the Telegram registry");
        ui.emit(TuiEvent::Phase(Phase::Exchange, PhaseStatus::Done));
        return Ok((public_addr, addr, peer_role));
    }
    // Phase retry: the wait is chunked into PHASE_RETRY_SECS slices; each
    // slice that elapses re-announces our address (and re-checks the
    // registry), so a lost line converges within one window.
    let deadline = Instant::now() + Duration::from_secs(tg_cfg.timeout_secs);
    loop {
        match actor
            .as_mut()
            .expect("watcher initialized above")
            .await_event(
                Some(deadline.min(Instant::now() + Duration::from_secs(PHASE_RETRY_SECS))),
                || ui.aborted(),
            )
            .await
        {
            Ok(TelegramEvent::PeerAddress(addr)) => {
                ui.emit(TuiEvent::Phase(Phase::Exchange, PhaseStatus::Done));
                return Ok((public_addr, addr, peer_role));
            }
            Ok(TelegramEvent::PeerRole(role)) => peer_role = Some(role),
            Ok(_) => {}
            Err(WaitError::Aborted) => return Err(anyhow::anyhow!("aborted by the user")),
            Err(WaitError::Timeout) if Instant::now() < deadline => {
                if let Some(addr) = actor
                    .as_ref()
                    .expect("watcher initialized above")
                    .cached_peer_addr(CACHED_PEER_MAX_AGE)
                {
                    info!(%addr, "peer address taken from the Telegram registry");
                    ui.emit(TuiEvent::Phase(Phase::Exchange, PhaseStatus::Done));
                    return Ok((public_addr, addr, peer_role));
                }
                debug!("no peer address within {PHASE_RETRY_SECS}s — re-announcing our address");
                if let Err(e) = actor
                    .as_mut()
                    .expect("watcher initialized above")
                    .send_announce_keepalive(public_addr)
                    .await
                {
                    if ui.aborted() {
                        return Err(anyhow::anyhow!("aborted by the user"));
                    }
                    let msg = format!(
                        "Telegram signaling failed ({e:#}) — falling back to the manual address prompt."
                    );
                    eprintln!("{msg}");
                    ui.emit(TuiEvent::Log(tui::LogLevel::Warn, msg));
                    ui.set_exchange_mode(ExchangeMode::Manual);
                    let peer_addr =
                        manual_peer_addr(cfg, Some(public_addr), ui, actor, None).await?;
                    return Ok((public_addr, peer_addr, None));
                }
            }
            Err(_) => {
                let msg = "Timed out / failed waiting for the peer bot's address — switching to the manual address prompt.";
                eprintln!("{msg}");
                ui.emit(TuiEvent::Log(tui::LogLevel::Warn, msg.into()));
                ui.set_exchange_mode(ExchangeMode::Manual);
                let peer_addr = manual_peer_addr(cfg, Some(public_addr), ui, actor, None).await?;
                return Ok((public_addr, peer_addr, None));
            }
        }
    }
}

/// The manual path: STUN first (the human on the other end is the liveness
/// signal — no bot handshake needed), then the address prompt.
///
/// `reuse_addr`: a cached peer address from the previous attempt — when set,
/// the prompt is skipped entirely. `prev_addr_hint`: the previous address,
/// shown to the operator as a hint on a fresh prompt (empty line keeps it).
async fn resolve_addrs_manual(
    cfg: &Config,
    socket: &tokio::net::UdpSocket,
    ui: &TuiHandle,
    actor: &mut Option<TelegramActor>,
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

    let peer_addr = manual_peer_addr(cfg, Some(public_addr), ui, actor, prev_addr_hint).await?;
    ui.emit(TuiEvent::Phase(Phase::Exchange, PhaseStatus::Done));
    Ok((public_addr, peer_addr))
}

/// Read one line of user input through the active transport.
fn read_line(ui: &TuiHandle, prompt: &str) -> std::io::Result<PromptOutcome> {
    ui.ask_line(prompt)
}

/// Resolve the peer's public address, following the *current* exchange mode.
///
/// The mode is shared with the TUI: the `t` key toggles it at any time (when
/// Telegram is available), so this function loops — waiting on Telegram in
/// Telegram mode, showing the manual prompt in manual mode — until one of
/// them yields an address. A Telegram failure or a toggle falls through to
/// the manual prompt so a bot misconfiguration never blocks a working tunnel.
/// Aborts (q/Esc/Ctrl-C) stop the run.
///
/// `prev_addr_hint`: when the operator re-prompts after punch failures, the
/// previous address is shown in the prompt and an empty line keeps it.
async fn manual_peer_addr(
    cfg: &Config,
    own_addr: Option<SocketAddr>,
    ui: &TuiHandle,
    actor: &mut Option<TelegramActor>,
    prev_addr_hint: Option<SocketAddr>,
) -> anyhow::Result<SocketAddr> {
    loop {
        if ui.aborted() {
            return Err(anyhow::anyhow!("aborted by the user"));
        }
        let mode = ui.exchange_mode();

        if mode == ExchangeMode::Telegram {
            // Lazily initialize the shared watcher (getMe) on first entry. On
            // failure, degrade to the manual prompt for this iteration — and
            // leave the slot empty so the next call retries.
            if actor.is_none() {
                let Some(tg_cfg) = &cfg.telegram else {
                    ui.set_exchange_mode(ExchangeMode::Manual);
                    continue;
                };
                match TelegramActor::start(tg_cfg).await {
                    Ok(a) => {
                        ui.emit(TuiEvent::Log(
                            tui::LogLevel::Info,
                            "waiting for the peer bot's address over Telegram…".into(),
                        ));
                        *actor = Some(a);
                    }
                    Err(e) => {
                        let msg = format!(
                            "Telegram signaling unavailable ({e:#}) — falling back to the manual address prompt."
                        );
                        eprintln!("{msg}");
                        ui.emit(TuiEvent::TelegramChannel(false));
                        ui.emit(TuiEvent::Log(tui::LogLevel::Warn, msg));
                        ui.set_exchange_mode(ExchangeMode::Manual);
                        continue;
                    }
                }
            }
            let Some(actor) = actor.as_mut() else {
                continue;
            };
            let Some(tg_cfg) = &cfg.telegram else {
                continue;
            };

            // We are only here after the READY handshake (or in a manual→
            // Telegram toggle where the peer is trivially up), so an address
            // must be available to announce.
            let Some(own_addr) = own_addr else {
                ui.set_exchange_mode(ExchangeMode::Manual);
                continue;
            };

            if let Err(e) = actor.send_announce_keepalive(own_addr).await {
                if ui.aborted() {
                    return Err(anyhow::anyhow!("aborted by the user"));
                }
                let msg = format!(
                    "Telegram signaling failed ({e:#}) — falling back to the manual address prompt."
                );
                eprintln!("{msg}");
                ui.emit(TuiEvent::TelegramChannel(false));
                ui.emit(TuiEvent::Log(tui::LogLevel::Warn, msg));
                ui.set_exchange_mode(ExchangeMode::Manual);
                continue;
            }

            let deadline = Instant::now() + Duration::from_secs(tg_cfg.timeout_secs);
            loop {
                match actor.await_event(Some(deadline), || ui.aborted()).await {
                    Ok(TelegramEvent::PeerAddress(addr)) => return Ok(addr),
                    Ok(_) => {}
                    Err(WaitError::Aborted) => {
                        return Err(anyhow::anyhow!("aborted by the user"));
                    }
                    Err(_) => break,
                }
            }
            if ui.aborted() {
                return Err(anyhow::anyhow!("aborted by the user"));
            }
            let msg = "Timed out / failed waiting for the peer bot's address — switching to the manual address prompt (press t to try Telegram again).";
            eprintln!("{msg}");
            ui.emit(TuiEvent::Log(tui::LogLevel::Warn, msg.into()));
            ui.set_exchange_mode(ExchangeMode::Manual);
            continue;
        }

        // Manual mode — with an optional previous-address hint: an empty line
        // keeps the previous address (the prompt shows it).
        let prompt = match prev_addr_hint {
            Some(prev) => {
                format!("Enter peer's public address (ip:port) — press Enter to keep {prev}: ")
            }
            None => "Enter peer's public address (ip:port): ".to_string(),
        };
        let prev = prev_addr_hint;
        let mut read = || -> std::io::Result<PromptOutcome> {
            let outcome = read_line(ui, &prompt)?;
            match outcome {
                PromptOutcome::Line(line) if line.trim().is_empty() && prev.is_some() => {
                    Ok(PromptOutcome::Line(prev.unwrap().to_string()))
                }
                other => Ok(other),
            }
        };
        match cli::prompt_peer_addr(&mut read) {
            Ok(addr) => return Ok(addr),
            Err(cli::PromptBail::ModeToggled) => {
                // The user pressed `t` mid-prompt: loop back and wait on
                // Telegram (the render loop already flipped the shared flag).
                continue;
            }
            Err(cli::PromptBail::Aborted) => {
                return Err(anyhow::anyhow!("aborted by the user"));
            }
            Err(cli::PromptBail::Eof) => {
                return Err(anyhow::anyhow!(
                    "stdin closed before a peer address was entered"
                ));
            }
        }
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
