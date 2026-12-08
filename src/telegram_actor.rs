//! The Telegram watcher — a dedicated task that owns the `getUpdates` stream.
//!
//! One instance, one owner: the watcher task is the only consumer of the
//! shared `getUpdates` cursor for the whole process. It observes and polls
//! events, classifies each line with the same rules as the rest of the
//! signaling layer, and decides what to do — the supervisor only ever talks
//! to the [`TelegramActor`] facade: it never sees a raw `UpdateMessage`,
//! never calls `getUpdates`, and never touches the cursor.
//!
//! Like the TUI render thread (`std::thread` + `mpsc` + handle, see
//! `src/tui.rs`), the watcher is decoupled from the pipeline through channels:
//! the supervisor issues commands (send READY / announce / BYE /
//! RENEGOTIATE) and awaits classified events on an unbounded event channel.
//! The pipeline emits `TuiEvent`s as before — nothing about the UI path
//! changed.

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Context;
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, info, warn};

use crate::config::TelegramConfig;
use crate::role::Role;
use crate::telegram::{GET_UPDATES_TIMEOUT_SECS, Telegram};

/// A classified event from the Telegram event stream — what the watcher
/// emits. The supervisor maps these onto its retry/abort decisions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TelegramEvent {
    /// The peer sent `PTUN READY` (fresh, secret-matching) — the peer is up.
    PeerReady,
    /// The peer sent `PTUN ROLE <client|server>` (fresh) — v1.1 role declaration.
    PeerRole(Role),
    /// The peer announced its address (`PTUN v1 <addr>`, fresh).
    PeerAddress(SocketAddr),
    /// The peer sent `PTUN BYE` (fresh) — graceful exit.
    PeerBye,
    /// The peer sent `PTUN RENEGOTIATE` (fresh) — re-establishing.
    PeerRenegotiate,
}

/// Commands the facade sends to the watcher. Each is awaitable via a oneshot
/// `ack` so the caller knows the send completed (or failed).
enum ActorCommand {
    Ready {
        role: Option<Role>,
        ack: oneshot::Sender<anyhow::Result<()>>,
    },
    Announce {
        addr: SocketAddr,
        /// When true, the watcher re-sends this address every
        /// `announce_interval_secs` — the presence heartbeat that keeps the
        /// peer's cached view of our address current (the Telegram layer's
        /// "DHT" beat).
        keepalive: bool,
        ack: oneshot::Sender<anyhow::Result<()>>,
    },
    Bye {
        ack: oneshot::Sender<anyhow::Result<()>>,
    },
    Renegotiate {
        ack: oneshot::Sender<anyhow::Result<()>>,
    },
}

/// Attempts for a *critical* send (READY / announce): a lost line stalls a
/// whole negotiation phase, so a transient Telegram failure retries with a
/// short backoff before giving up. Best-effort sends (BYE / RENEGOTIATE /
/// heartbeat) stay one-shot.
const SEND_RETRIES: u32 = 3;

/// Send `f` up to [`SEND_RETRIES`] times with a 1 s × attempt backoff.
async fn send_with_retry<F, Fut>(what: &str, mut f: F) -> anyhow::Result<()>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<()>>,
{
    let mut last = anyhow::anyhow!("{what}: not attempted");
    for attempt in 1..=SEND_RETRIES {
        match f().await {
            Ok(()) => return Ok(()),
            Err(e) => {
                debug!(attempt, what, error = %format!("{e:#}"), "telegram send failed — retrying");
                last = e;
                if attempt < SEND_RETRIES {
                    tokio::time::sleep(Duration::from_secs(attempt as u64)).await;
                }
            }
        }
    }
    Err(last)
}

/// How an [`TelegramActor::await_event`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitError {
    /// The deadline passed.
    Timeout,
    /// The `is_aborted()` closure returned true.
    Aborted,
    /// The watcher task ended — the facade is unusable.
    Closed,
}

/// Handle for the watcher task. Owns no I/O directly — everything lives in
/// the task; this is the only handle the pipeline gets.
pub struct TelegramActor {
    commands: mpsc::UnboundedSender<ActorCommand>,
    events: mpsc::UnboundedReceiver<TelegramEvent>,
    stop: Arc<AtomicBool>,
    /// Events handed back via [`push_back`](Self::push_back); replayed by
    /// [`await_event`](Self::await_event) before anything new arrives.
    pending: VecDeque<TelegramEvent>,
    /// The watcher's cache of the peer's newest announcement — the Telegram
    /// layer's "DHT" record. Updated by the watcher on every fresh
    /// `PTUN v1` line, independent of who consumes the event stream, so a
    /// monitor that ate the event cannot starve a later handshake.
    peer_record: Arc<Mutex<Option<(SocketAddr, Instant)>>>,
}

impl TelegramActor {
    /// Create the handle and spawn the watcher task. Performs `getMe` for
    /// our own bot id (synchronously, once).
    pub async fn start(cfg: &TelegramConfig) -> anyhow::Result<Self> {
        let telegram = Telegram::init(cfg).await?;
        let secret = cfg.secret.clone().unwrap_or_default().trim().to_string();
        anyhow::ensure!(
            !secret.is_empty(),
            "config: `[telegram].secret` must not be empty"
        );
        let (commands, cmd_rx) = mpsc::unbounded_channel();
        let (event_tx, events_rx) = mpsc::unbounded_channel();
        let stop = Arc::new(AtomicBool::new(false));
        let task_stop = stop.clone();
        let peer_record = Arc::new(Mutex::new(None));
        let heartbeat_interval = if cfg.announce_interval_secs > 0 {
            Some(Duration::from_secs(cfg.announce_interval_secs))
        } else {
            None
        };
        tokio::spawn(run_watcher(
            telegram,
            secret,
            cmd_rx,
            event_tx,
            task_stop,
            peer_record.clone(),
            heartbeat_interval,
        ));
        Ok(Self {
            commands,
            events: events_rx,
            stop,
            pending: VecDeque::new(),
            peer_record,
        })
    }

    /// The peer's newest announced address, if the watcher has seen one
    /// within `max_age` — the Telegram layer's DHT lookup. The watcher
    /// updates this on every fresh `PTUN v1` line regardless of who consumes
    /// the event stream, so it survives events eaten by other phases.
    pub fn cached_peer_addr(&self, max_age: Duration) -> Option<SocketAddr> {
        self.peer_record
            .lock()
            .ok()?
            .filter(|(_, seen)| seen.elapsed() < max_age)
            .map(|(addr, _)| addr)
    }

    /// Hand an event back so a *later* phase can still see it. The event
    /// stream is single-consumer: a monitor that consumes, say, the peer's
    /// `READY` to wake a retry must not starve the next attempt's handshake,
    /// which awaits exactly that event. Pushed-back events replay first and
    /// in order (they were classified fresh when the watcher saw them — the
    /// replay only bridges phases of the *same* process, seconds apart).
    pub fn push_back(&mut self, ev: TelegramEvent) {
        self.pending.push_back(ev);
    }

    /// Send our readiness handshake (`PTUN READY`, plus `PTUN ROLE` when the
    /// caller declares its role). Awaits the send ack.
    pub async fn send_ready(&self, role: Option<Role>) -> anyhow::Result<()> {
        let (tx, rx) = oneshot::channel();
        self.commands
            .send(ActorCommand::Ready { role, ack: tx })
            .context("watcher stopped")?;
        rx.await.context("watcher dropped the ack")?
    }

    /// Announce our address (`PTUN v1 <addr>`). Awaits the send ack. The
    /// send is retried up to [`SEND_RETRIES`] times — a lost announcement
    /// stalls the peer's whole punch.
    pub async fn send_announce(&self, addr: SocketAddr) -> anyhow::Result<()> {
        self.dispatch_announce(addr, false).await
    }

    /// Announce our address AND arm the presence heartbeat: the watcher
    /// re-sends the line every `[telegram].announce_interval_secs`, so the
    /// peer's cached record of our address stays current across NAT rebinds
    /// and lease changes.
    pub async fn send_announce_keepalive(&self, addr: SocketAddr) -> anyhow::Result<()> {
        self.dispatch_announce(addr, true).await
    }

    async fn dispatch_announce(&self, addr: SocketAddr, keepalive: bool) -> anyhow::Result<()> {
        let (tx, rx) = oneshot::channel();
        self.commands
            .send(ActorCommand::Announce {
                addr,
                keepalive,
                ack: tx,
            })
            .context("watcher stopped")?;
        rx.await.context("watcher dropped the ack")?
    }

    /// Drop pushed-back `PeerAddress` / `PeerReady` / `PeerRole` events from
    /// the replay queue. Used when a liveness event arrives while a phase is
    /// already handling the peer's presence (e.g. a duplicate heartbeat while
    /// punching toward a known address): the event was consumed to wake the
    /// phase, and keeping a copy would replay instantly and spin.
    pub fn drain_liveness(&mut self) {
        self.pending.retain(|ev| {
            !matches!(
                ev,
                TelegramEvent::PeerAddress(_)
                    | TelegramEvent::PeerReady
                    | TelegramEvent::PeerRole(_)
            )
        });
    }

    /// Send our `PTUN BYE` line (graceful quit). Best-effort — the watcher
    /// bounds the send; failures are logged, never propagated.
    pub async fn send_bye(&self) -> anyhow::Result<()> {
        let (tx, rx) = oneshot::channel();
        self.commands
            .send(ActorCommand::Bye { ack: tx })
            .context("watcher stopped")?;
        rx.await.context("watcher dropped the ack")?
    }

    /// Send our `PTUN RENEGOTIATE` line (about to re-establish). Same
    /// best-effort semantics as [`send_bye`](Self::send_bye).
    pub async fn send_renegotiate(&self) -> anyhow::Result<()> {
        let (tx, rx) = oneshot::channel();
        self.commands
            .send(ActorCommand::Renegotiate { ack: tx })
            .context("watcher stopped")?;
        rx.await.context("watcher dropped the ack")?
    }

    /// Wait for the next classified event. `deadline` bounds the wait
    /// (`None` = no bound); `is_aborted` is checked before every poll.
    /// Returns the event, or [`WaitError::Timeout`] / [`WaitError::Aborted`] /
    /// [`WaitError::Closed`].
    pub async fn await_event(
        &mut self,
        deadline: Option<Instant>,
        is_aborted: impl Fn() -> bool + Send,
    ) -> Result<TelegramEvent, WaitError> {
        if is_aborted() {
            return Err(WaitError::Aborted);
        }
        // Pushed-back events replay before anything new arrives.
        if let Some(ev) = self.pending.pop_front() {
            return Ok(ev);
        }
        if let Some(d) = deadline {
            let remaining = d.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(WaitError::Timeout);
            }
            match tokio::time::timeout(remaining, self.events.recv()).await {
                Ok(Some(ev)) => Ok(ev),
                Ok(None) => Err(WaitError::Closed),
                Err(_) => Err(WaitError::Timeout),
            }
        } else {
            match self.events.recv().await {
                Some(ev) => Ok(ev),
                None => Err(WaitError::Closed),
            }
        }
    }
}

impl Drop for TelegramActor {
    fn drop(&mut self) {
        // Ask the watcher to stop; the task exits within ~50 ms.
        self.stop.store(true, Ordering::Relaxed);
    }
}

/// The watcher task body: owns the cursor and all Telegram I/O. Runs until
/// the `stop` flag is set or the command channel closes.
async fn run_watcher(
    telegram: Telegram,
    secret: String,
    mut cmd_rx: mpsc::UnboundedReceiver<ActorCommand>,
    event_tx: mpsc::UnboundedSender<TelegramEvent>,
    stop: Arc<AtomicBool>,
    peer_record: Arc<Mutex<Option<(SocketAddr, Instant)>>>,
    heartbeat_interval: Option<Duration>,
) {
    let own_id = telegram.own_bot_id().unwrap_or(0);
    let mut cursor: i64 = 0;
    // Presence heartbeat state: the address to re-announce (set by an
    // Announce command with `keepalive`) and when the next beat is due.
    let mut heartbeat_addr: Option<SocketAddr> = None;
    let mut heartbeat_due: Option<Instant> = None;
    loop {
        if stop.load(Ordering::Relaxed) {
            return;
        }
        let stop_watch = async {
            loop {
                if stop.load(Ordering::Relaxed) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        let poll = telegram.fetch_updates(cursor, GET_UPDATES_TIMEOUT_SECS);
        // Arm the heartbeat branch only while a beat is actually due — a
        // never-ready future keeps `select!` off this branch entirely.
        let hb = heartbeat_due.map(|d| tokio::time::sleep_until(d.into()));
        tokio::select! {
            _ = stop_watch => return,
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(ActorCommand::Ready { role, ack }) => {
                        // A lost READY stalls the peer's handshake too —
                        // retry transient failures before giving up.
                        let res = send_with_retry("PTUN READY", || {
                            let telegram = &telegram;
                            let secret = &secret;
                            async move {
                                tokio::time::timeout(
                                    Duration::from_secs(10),
                                    send_ready(telegram, secret, role),
                                )
                                .await
                                .map_err(|_| anyhow::anyhow!("PTUN READY send timed out"))
                                .and_then(|r| r)
                            }
                        })
                        .await;
                        if let Err(e) = &res { debug!("PTUN READY send failed: {e:#}"); }
                        let _ = ack.send(res);
                    }
                    Some(ActorCommand::Announce { addr, keepalive, ack }) => {
                        let res = send_with_retry("PTUN v1", || {
                            let telegram = &telegram;
                            async move {
                                tokio::time::timeout(
                                    Duration::from_secs(10),
                                    telegram.send_announce(addr),
                                )
                                .await
                                .map_err(|_| anyhow::anyhow!("PTUN v1 send timed out"))
                                .and_then(|r| r)
                            }
                        })
                        .await;
                        if keepalive && let (Some(()), Some(interval)) = (res.as_ref().ok(), heartbeat_interval) {
                            heartbeat_addr = Some(addr);
                            heartbeat_due = Some(Instant::now() + interval);
                            info!(%addr, interval_secs = interval.as_secs(), "presence heartbeat armed");
                        }
                        let _ = ack.send(res);
                    }
                    Some(ActorCommand::Bye { ack }) => {
                        // The peer is gone — stop the presence beat with it.
                        heartbeat_addr = None;
                        heartbeat_due = None;
                        let res = tokio::time::timeout(
                            Duration::from_secs(2),
                            telegram.send_bye(&secret),
                        )
                        .await
                        .map_err(|_| anyhow::anyhow!("PTUN BYE send timed out"))
                        .and_then(|r| r);
                        if let Err(e) = &res { debug!("PTUN BYE send failed: {e:#}"); }
                        let _ = ack.send(res);
                    }
                    Some(ActorCommand::Renegotiate { ack }) => {
                        let res = tokio::time::timeout(
                            Duration::from_secs(2),
                            telegram.send_renegotiate(&secret),
                        )
                        .await
                        .map_err(|_| anyhow::anyhow!("PTUN RENEGOTIATE send timed out"))
                        .and_then(|r| r);
                        if let Err(e) = &res { debug!("PTUN RENEGOTIATE send failed: {e:#}"); }
                        let _ = ack.send(res);
                    }
                    None => return, // commands channel closed — actor dropped
                }
            }
            _ = async {
                match hb {
                    Some(s) => s.await,
                    None => std::future::pending::<()>().await,
                }
            } => {
                // Presence heartbeat: re-announce our address so the peer's
                // cached record survives NAT rebinds and lease changes. One
                // shot per beat; a failed beat is simply retried next tick.
                if let (Some(addr), Some(interval)) = (heartbeat_addr, heartbeat_interval) {
                    let res = tokio::time::timeout(
                        Duration::from_secs(10),
                        telegram.send_announce(addr),
                    )
                    .await
                    .map_err(|_| anyhow::anyhow!("heartbeat announce timed out"))
                    .and_then(|r| r);
                    match &res {
                        Ok(()) => debug!(%addr, "presence heartbeat sent"),
                        Err(e) => warn!(%addr, error = %format!("{e:#}"), "presence heartbeat failed; retrying next beat"),
                    }
                    heartbeat_due = Some(Instant::now() + interval);
                }
            }
            result = poll => {
                match result {
                    Ok(msgs) => {
                        for msg in msgs {
                            if msg.update_id + 1 > cursor {
                                cursor = msg.update_id + 1;
                            }
                            let Some(event) = telegram.classify_event(&msg, own_id, &secret) else {
                                continue;
                            };
                            // Keep the peer's newest announcement in the
                            // registry — the DHT record — regardless of who
                            // consumes the event stream.
                            if let TelegramEvent::PeerAddress(addr) = event {
                                let mut rec = peer_record.lock().expect("peer record mutex");
                                let changed = rec
                                    .as_ref()
                                    .map(|(prev, _)| *prev != addr)
                                    .unwrap_or(true);
                                *rec = Some((addr, Instant::now()));
                                if changed {
                                    info!(%addr, "peer address record updated (telegram registry)");
                                }
                            }
                            debug!(event = ?event, "watcher emitted event");
                            let _ = event_tx.send(event);
                        }
                    }
                    Err(e) => {
                        // A transient Telegram failure must never kill the
                        // watcher — log and keep watching.
                        warn!(error = %e, "getUpdates failed; retrying");
                        tokio::time::sleep(Duration::from_millis(500)).await;
                    }
                }
            }
        }
    }
}

/// Send `PTUN READY` (+ `PTUN ROLE` when the caller declared a role). A
/// legacy peer ignores the ROLE line — absence of the peer's own role line
/// means "IP-derived fallback".
async fn send_ready(telegram: &Telegram, secret: &str, role: Option<Role>) -> anyhow::Result<()> {
    telegram.send_ready(secret).await?;
    if let Some(role) = role {
        telegram.send_role(role).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Build an actor wired to a test-controlled event channel (no I/O).
    fn test_actor() -> (TelegramActor, mpsc::UnboundedSender<TelegramEvent>) {
        let (commands, _cmd_rx) = mpsc::unbounded_channel();
        let (event_tx, events_rx) = mpsc::unbounded_channel();
        (
            TelegramActor {
                commands,
                events: events_rx,
                stop: Arc::new(AtomicBool::new(false)),
                pending: VecDeque::new(),
                peer_record: Arc::new(Mutex::new(None)),
            },
            event_tx,
        )
    }

    #[tokio::test]
    async fn pushed_back_events_replay_before_live_channel() {
        let addr: SocketAddr = "127.0.0.1:1234".parse().unwrap();
        let (mut actor, event_tx) = test_actor();
        actor.push_back(TelegramEvent::PeerReady);
        actor.push_back(TelegramEvent::PeerAddress(addr));
        event_tx
            .send(TelegramEvent::PeerRole(Role::Server))
            .unwrap();

        let no_abort = || false;
        assert_eq!(
            actor.await_event(None, no_abort).await.unwrap(),
            TelegramEvent::PeerReady
        );
        assert_eq!(
            actor.await_event(None, no_abort).await.unwrap(),
            TelegramEvent::PeerAddress(addr)
        );
        assert_eq!(
            actor.await_event(None, no_abort).await.unwrap(),
            TelegramEvent::PeerRole(Role::Server)
        );
    }

    #[tokio::test]
    async fn await_event_reports_abort_before_replaying() {
        let (mut actor, _event_tx) = test_actor();
        actor.push_back(TelegramEvent::PeerReady);
        let err = actor
            .await_event(None, || true)
            .await
            .expect_err("aborted closure must win");
        assert!(matches!(err, WaitError::Aborted));
    }

    #[tokio::test]
    async fn drain_liveness_keeps_signals() {
        let (mut actor, _event_tx) = test_actor();
        let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
        actor.push_back(TelegramEvent::PeerAddress(addr));
        actor.push_back(TelegramEvent::PeerReady);
        actor.push_back(TelegramEvent::PeerRole(Role::Server));
        actor.push_back(TelegramEvent::PeerBye);
        actor.drain_liveness();
        // Only the one-shot BYE survives the drain.
        let no_abort = || false;
        assert_eq!(
            actor.await_event(None, no_abort).await.unwrap(),
            TelegramEvent::PeerBye
        );
    }

    #[test]
    fn send_with_retry_succeeds_after_transient_failures() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let mut calls = 0u32;
            let res = send_with_retry("test", || {
                calls += 1;
                async move {
                    if calls < 2 {
                        anyhow::bail!("transient")
                    } else {
                        Ok(())
                    }
                }
            })
            .await;
            assert!(res.is_ok());
            assert_eq!(calls, 2);
        });
    }

    #[tokio::test]
    async fn send_with_retry_gives_up_after_budget() {
        // Two failures then success would pass; all failures must error out
        // after exactly SEND_RETRIES attempts.
        let calls = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let c = calls.clone();
        let res = tokio::time::timeout(
            Duration::from_secs(30),
            send_with_retry("test", || {
                c.fetch_add(1, Ordering::SeqCst);
                async move { anyhow::bail!("always fails") }
            }),
        )
        .await
        .expect("retry budget must stay bounded");
        assert!(res.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), SEND_RETRIES);
    }
}
