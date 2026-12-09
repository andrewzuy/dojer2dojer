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

/// One parsed announcement line — the payload of a `PTUN v1` / `PTUN v2`
/// message before the registry gate decides whether it is accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PeerAnnounce {
    /// Run identifier of the announcing process (0 = legacy `PTUN v1` line,
    /// which carries no ordering information).
    pub epoch: u32,
    /// Monotonic announcement counter within the run (0 for legacy lines).
    pub seq: u32,
    /// Telegram server time the message was sent (unix seconds; 0 = unknown).
    /// The cross-run ordering key: a *delayed* line from an older run of
    /// the peer carries an older `date`, while a genuine restart always
    /// carries a newer one — and unlike local clocks, both sides read the
    /// same server's time, so there is no skew to worry about.
    pub date: i64,
    /// The announced public address.
    pub addr: SocketAddr,
}

/// One classified Telegram line — what the watcher acts on. Signals and
/// role/ready lines map straight onto the event stream; announcements go
/// through the registry gate first (see [`announce_supersedes`]).
#[derive(Debug, Clone)]
pub(crate) enum Classified {
    /// A signal / readiness / role line — emitted to the event stream as-is.
    Event(TelegramEvent),
    /// An address announcement — gated against the peer-address registry.
    Announce(PeerAnnounce),
}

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
    /// The peer announced its address (`PTUN v1`/`PTUN v2 <addr>`, fresh
    /// and accepted by the registry gate — stale or out-of-order lines are
    /// dropped by the watcher and never reach the event stream).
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
    /// layer's "DHT" record. Updated by the watcher on every accepted
    /// announcement, independent of who consumes the event stream, so a
    /// monitor that ate the event cannot starve a later handshake.
    peer_record: Arc<Mutex<PeerRegistry>>,
}

/// The watcher's registry entry for the peer's newest *accepted*
/// announcement.
#[derive(Debug, Clone, Copy)]
struct PeerRecord {
    epoch: u32,
    seq: u32,
    /// Telegram server time of the accepted message (0 = unknown).
    date: i64,
    addr: SocketAddr,
    seen: Instant,
}

/// The peer-address registry: the newest accepted announcement plus a small
/// ring of already-seen `(epoch, seq)` pairs, so a *delayed* line (a
/// duplicate or an out-of-order redelivery — even from the peer's previous
/// run) can never flip the record back to an outdated address.
#[derive(Debug, Default)]
struct PeerRegistry {
    current: Option<PeerRecord>,
    recent: VecDeque<(u32, u32)>,
}

/// How many `(epoch, seq)` pairs the seen-ring remembers. At the default
/// 20 s heartbeat that is ~3 minutes of beats — comfortably longer than any
/// realistic Telegram delivery delay.
const SEEN_RING_CAP: usize = 8;

/// Does announcement `next` supersede the registry's current record?
///
/// - Legacy `PTUN v1` lines (epoch 0) carry no ordering information: they
///   are accepted while the record is also legacy or empty (last-arrival
///   wins, exactly like before), but they never overwrite an *ordered* v2
///   record — a downgrade could only reintroduce ordering hazards.
/// - An ordered line already in the seen ring is a delayed duplicate /
///   reorder — rejected.
/// - An ordered line from a *different* epoch is a peer restart — it wins,
///   but only when its Telegram `date` is at least as new as the record's:
///   a *delayed* line from an older run carries an older `date` and is
///   rejected even though its epoch differs.
/// - Within one epoch, a strictly newer `seq` wins; an older or equal `seq`
///   that somehow missed the ring (evicted) is still rejected.
fn announce_supersedes(
    current: Option<&PeerRecord>,
    recent: &VecDeque<(u32, u32)>,
    next: &PeerAnnounce,
) -> bool {
    if next.epoch == 0 {
        // Legacy line: only meaningful against an empty/legacy record.
        return match current {
            None => true,
            Some(cur) => cur.epoch == 0,
        };
    }
    if recent.contains(&(next.epoch, next.seq)) {
        return false;
    }
    match current {
        None => true,
        Some(cur) if cur.epoch == 0 => true, // v2 supersedes a legacy record
        // A different epoch is a restart — unless the line is *older* than
        // the record, which marks a delayed redelivery of the previous run.
        Some(cur) if cur.epoch != next.epoch => next.date >= cur.date,
        Some(cur) => next.seq > cur.seq,
    }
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
        let peer_record = Arc::new(Mutex::new(PeerRegistry::default()));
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
    /// updates this on every accepted announcement line regardless of who consumes
    /// the event stream, so it survives events eaten by other phases.
    pub fn cached_peer_addr(&self, max_age: Duration) -> Option<SocketAddr> {
        self.peer_record
            .lock()
            .ok()?
            .current
            .filter(|rec| rec.seen.elapsed() < max_age)
            .map(|rec| rec.addr)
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

    /// Announce our address (`PTUN v2 <epoch> <seq> <addr>`). Awaits the send ack. The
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
    peer_record: Arc<Mutex<PeerRegistry>>,
    heartbeat_interval: Option<Duration>,
) {
    let own_id = telegram.own_bot_id().unwrap_or(0);
    // Skip the pending update backlog: `getUpdates` re-delivers every
    // unacknowledged update, and those lines may predate this run (old
    // addresses from a previous session). Draining keeps them out of the
    // registry; on a drain failure we fall back to the old behavior and
    // rely on the per-line staleness gates instead.
    let mut cursor: i64 = match telegram.drain_backlog().await {
        Ok(c) => {
            if c > 0 {
                info!(
                    cursor = c,
                    "skipped pending telegram update backlog (pre-run lines)"
                );
            }
            c
        }
        Err(e) => {
            warn!(error = %format!("{e:#}"), "telegram backlog drain failed — starting from the beginning");
            0
        }
    };
    // Presence heartbeat state: the address to re-announce (set by an
    // Announce command with `keepalive`) and when the next beat is due.
    let mut heartbeat_addr: Option<SocketAddr> = None;
    let mut heartbeat_due: Option<Instant> = None;
    // Consecutive getUpdates failures — drives the log escalation above.
    let mut poll_failures = 0u32;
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
                        let res = send_with_retry("PTUN v2", || {
                            let telegram = &telegram;
                            async move {
                                tokio::time::timeout(
                                    Duration::from_secs(10),
                                    telegram.send_announce(addr),
                                )
                                .await
                                .map_err(|_| anyhow::anyhow!("PTUN v2 send timed out"))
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
                        poll_failures = 0;
                        for msg in msgs {
                            if msg.update_id + 1 > cursor {
                                cursor = msg.update_id + 1;
                            }
                            let Some(classified) = telegram.classify_event(&msg, own_id, &secret) else {
                                continue;
                            };
                            match classified {
                                Classified::Event(event) => {
                                    // A peer that said goodbye is not at its
                                    // last announced address any more — drop
                                    // the registry entry so the handshake
                                    // fast path can't serve a dead record
                                    // while the peer restarts elsewhere.
                                    if matches!(event, TelegramEvent::PeerBye) {
                                        let mut reg =
                                            peer_record.lock().expect("peer record mutex");
                                        if reg.current.take().is_some() {
                                            info!("peer BYE — peer address record invalidated");
                                        }
                                    }
                                    debug!(event = ?event, "watcher emitted event");
                                    let _ = event_tx.send(event);
                                }
                                Classified::Announce(ann) => {
                                    // Keep the peer's newest announcement in
                                    // the registry — the DHT record — but
                                    // only when it *supersedes* what we have:
                                    // delayed, duplicated or reordered lines
                                    // (even from a previous run of the peer)
                                    // must never clobber it with an outdated
                                    // address. Rejected lines are dropped
                                    // silently — emitting them would let the
                                    // supervisor re-punch toward a dead
                                    // address.
                                    let mut reg =
                                        peer_record.lock().expect("peer record mutex");
                                    if !announce_supersedes(reg.current.as_ref(), &reg.recent, &ann) {
                                        debug!(
                                            addr = %ann.addr,
                                            epoch = ann.epoch,
                                            seq = ann.seq,
                                            "dropped stale/out-of-order peer announcement"
                                        );
                                        continue;
                                    }
                                    let changed = reg
                                        .current
                                        .as_ref()
                                        .map(|rec| rec.addr != ann.addr)
                                        .unwrap_or(true);
                                    reg.current = Some(PeerRecord {
                                        epoch: ann.epoch,
                                        seq: ann.seq,
                                        date: ann.date,
                                        addr: ann.addr,
                                        seen: Instant::now(),
                                    });
                                    reg.recent.push_back((ann.epoch, ann.seq));
                                    if reg.recent.len() > SEEN_RING_CAP {
                                        reg.recent.pop_front();
                                    }
                                    if changed {
                                        info!(
                                            addr = %ann.addr,
                                            epoch = ann.epoch,
                                            seq = ann.seq,
                                            "peer address record updated (telegram registry)"
                                        );
                                    }
                                    let _ = event_tx.send(TelegramEvent::PeerAddress(ann.addr));
                                }
                            }
                        }
                    }
                    Err(e) => {
                        // A transient Telegram failure must never kill the
                        // watcher — log and keep watching. Escalate when the
                        // stream stays down: a permanently deaf watcher means
                        // no signal can ever arrive again (e.g. a 409
                        // conflict — another process is polling with this bot
                        // token).
                        poll_failures += 1;
                        let chain = format!("{e:#}");
                        if poll_failures == 1 || poll_failures.is_multiple_of(20) {
                            if chain.contains("409") {
                                warn!(
                                    failures = poll_failures,
                                    "{chain} — Telegram conflict: another process is \
                                     polling getUpdates with this bot token; stop the \
                                     duplicate runner, this node stays deaf until it does"
                                );
                            } else {
                                warn!(
                                    failures = poll_failures,
                                    error = %chain,
                                    "getUpdates failed; retrying"
                                );
                            }
                        } else {
                            debug!(failures = poll_failures, error = %chain, "getUpdates failed; retrying");
                        }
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
                peer_record: Arc::new(Mutex::new(PeerRegistry::default())),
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

    // ---- registry gate: announce_supersedes -----------------------------

    fn rec(epoch: u32, seq: u32, date: i64, addr: &str) -> PeerRecord {
        PeerRecord {
            epoch,
            seq,
            date,
            addr: addr.parse().unwrap(),
            seen: Instant::now(),
        }
    }

    fn ann(epoch: u32, seq: u32, date: i64, addr: &str) -> PeerAnnounce {
        PeerAnnounce {
            epoch,
            seq,
            date,
            addr: addr.parse().unwrap(),
        }
    }

    #[test]
    fn gate_accepts_first_announcement() {
        let recent = VecDeque::new();
        assert!(announce_supersedes(
            None,
            &recent,
            &ann(77, 1, 100, "1.2.3.4:1")
        ));
        // Legacy line into an empty registry: accepted (last-arrival wins).
        assert!(announce_supersedes(
            None,
            &recent,
            &ann(0, 0, 100, "1.2.3.4:1")
        ));
    }

    #[test]
    fn gate_orders_lines_within_one_epoch() {
        let recent = VecDeque::new();
        let cur = rec(77, 5, 100, "1.2.3.4:1");
        // Newer seq wins (even for the same address — an ordered heartbeat).
        assert!(announce_supersedes(
            Some(&cur),
            &recent,
            &ann(77, 6, 100, "1.2.3.4:1")
        ));
        assert!(announce_supersedes(
            Some(&cur),
            &recent,
            &ann(77, 9, 100, "9.9.9.9:2")
        ));
        // Older or equal seq: a delayed/reordered line — rejected.
        assert!(!announce_supersedes(
            Some(&cur),
            &recent,
            &ann(77, 4, 100, "9.9.9.9:2")
        ));
        assert!(!announce_supersedes(
            Some(&cur),
            &recent,
            &ann(77, 5, 100, "9.9.9.9:2")
        ));
    }

    #[test]
    fn gate_rejects_seen_duplicates_even_after_the_ring_moved_on() {
        let mut recent = VecDeque::new();
        let cur = rec(77, 9, 100, "1.2.3.4:1");
        recent.push_back((77, 8));
        recent.push_back((77, 9));
        // A delayed redelivery of (77, 8): not newer than the record anyway,
        // and the seen ring confirms it.
        assert!(!announce_supersedes(
            Some(&cur),
            &recent,
            &ann(77, 8, 100, "9.9.9.9:2")
        ));
    }

    #[test]
    fn gate_lets_a_restarted_peer_win() {
        let recent = VecDeque::new();
        let cur = rec(77, 9, 100, "1.2.3.4:1");
        // A fresh run of the peer (new epoch, newer Telegram date) supersedes
        // the old record — that is exactly the peer-restart case.
        assert!(announce_supersedes(
            Some(&cur),
            &recent,
            &ann(78, 1, 150, "5.6.7.8:3")
        ));
        // Same second also counts (>=): ordering within a second is moot.
        assert!(announce_supersedes(
            Some(&cur),
            &recent,
            &ann(78, 1, 100, "5.6.7.8:3")
        ));
    }

    #[test]
    fn gate_rejects_a_delayed_line_from_an_older_run() {
        let recent = VecDeque::new();
        let cur = rec(77, 1, 200, "1.2.3.4:1");
        // A *delayed* redelivery of the previous run: different epoch, but
        // its Telegram date is older than the record's — it must not flip
        // the registry back to an outdated address.
        assert!(!announce_supersedes(
            Some(&cur),
            &recent,
            &ann(76, 9, 150, "9.9.9.9:2")
        ));
    }

    #[test]
    fn gate_protects_ordered_records_from_legacy_lines() {
        let recent = VecDeque::new();
        let cur = rec(77, 9, 100, "1.2.3.4:1");
        // A legacy line must never clobber an ordered record.
        assert!(!announce_supersedes(
            Some(&cur),
            &recent,
            &ann(0, 0, 100, "9.9.9.9:2")
        ));
        // Legacy vs legacy keeps the old last-arrival-wins behavior.
        let legacy = rec(0, 0, 100, "1.2.3.4:1");
        assert!(announce_supersedes(
            Some(&legacy),
            &recent,
            &ann(0, 0, 100, "9.9.9.9:2")
        ));
        // A v2 line supersedes a legacy record.
        assert!(announce_supersedes(
            Some(&legacy),
            &recent,
            &ann(77, 1, 100, "9.9.9.9:2")
        ));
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
