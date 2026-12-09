//! Telegram bot-to-bot signaling (optional second negotiation channel).
//!
//! Besides the manual "type the peer's address into the prompt" exchange, two
//! peers can exchange their public addresses automatically through a private
//! Telegram chat between *two bots* — one per machine — using Telegram's
//! [bot-to-bot communication](https://core.telegram.org/api/bots/bot-to-bot).
//!
//! **Transport: the Bot API, long-polling.** Each bot needs only its API token
//! (from @BotFather) and the *user id* of the peer's bot. We `sendMessage`
//! our address to the peer bot and long-poll `getUpdates` until a message
//! carrying the peer's address arrives. No MTProto auth handshake, no
//! `dc_id` ceremony — just plain HTTPS to `api.telegram.org`.
//!
//! **Prerequisites** (per the Telegram docs):
//! - Bot-to-Bot Communication Mode is enabled in @BotFather for **both** bots
//!   (otherwise sending returns `USER_BOT_TO_BOT_DISABLED`);
//! - `privacy` is irrelevant here: private bot-to-bot messages are delivered
//!   to `getUpdates` as ordinary `message` updates.
//!
//! **Protocol.** Two kinds of one-line text, both self-describing:
//!
//! ```text
//! PTUN READY <secret>     ; "I'm up and listening" (sent at startup, before STUN)
//! PTUN ROLE <client|server>
//!                         ; role declaration (v1.1, optional; sent right after
//!                         ; READY; legacy peers ignore it — its absence means
//!                         ; "IP-derived fallback" on the other side)
//! PTUN v2 <epoch> <seq> <ip:port>
//!                         ; the public address (sent only after the READY
//!                         ; handshake). <epoch> is a random non-zero u32 that
//!                         ; identifies THIS run of the process (a peer restart
//!                         ; gets a fresh one); <seq> counts announcements
//!                         ; within a run, monotonically. Together they let the
//!                         ; receiver order announcements and reject delayed,
//!                         ; reordered or replayed lines that would otherwise
//!                         ; clobber the registry with an outdated address.
//! PTUN v1 <ip:port>       ; legacy address line (v1.0 peers). Still accepted
//!                         ; on receive — no ordering info, so it only updates
//!                         ; the registry while no ordered v2 record exists.
//! PTUN BYE <secret>       ; "I am exiting gracefully" (sent once, at quit)
//! PTUN RENEGOTIATE <secret>
//!                         ; "I am re-establishing" (sent when entering the
//!                         ; retry/backoff phase)
//! ```
//!
//! **Readiness handshake (the `PTUN READY` line).** Each side announces
//! `PTUN READY <secret>` to the peer bot at startup — *before* it discovers
//! its public address — and waits for the peer bot's `PTUN READY` line. Only
//! once both sides know the other is up do they call STUN and announce their
//! `PTUN v1` address. Without this gate the messages cross in flight and a
//! side can end up punching toward the peer's *previous* run's address.
//! The `<secret>` (a shared `[telegram].secret` value) proves the READY line
//! is the peer's, not a stale or foreign message; the `date` staleness check
//! guards against READY lines from earlier runs.
//!
//! **Stale-announcement handling.** Each side re-announces its address on a
//! presence heartbeat (`[telegram].announce_interval_secs`), so the *newest*
//! `PTUN` line in the bot's update queue is the peer's most recent
//! announcement — and an address change (NAT rebind, new lease) reaches the
//! peer within one interval. Three layers keep an outdated address out of
//! the registry:
//! - the watcher drops any stale line (older than [`MAX_ADDR_AGE_SECS`]) —
//!   a replayed announcement from the peer's previous run must never be
//!   accepted as a fresh address;
//! - at startup the watcher *drains* the pending update backlog
//!   ([`Telegram::drain_backlog`]) instead of consuming it — Telegram
//!   re-delivers every unacknowledged update when a cursor starts at 0,
//!   and those lines may predate this run entirely;
//! - `PTUN v2` lines carry `(epoch, seq)` ordering: the watcher accepts a
//!   line only when it supersedes the cached record (see
//!   [`announce_supersedes`](crate::telegram_actor::announce_supersedes)),
//!   so a delayed or reordered line — even one from the peer's previous
//!   run — can no longer flip the record back to an outdated address.
//!
//! The watcher caches the newest accepted announcement (see
//! [`TelegramActor`](crate::telegram_actor::TelegramActor)) — the "DHT"
//! record a later handshake can look up instead of re-exchanging. A `PTUN
//! BYE` invalidates the record outright: a peer that said goodbye is not
//! at its last announced address any more.
//!
//! **Loop prevention** (the docs warn bots must terminate predictably):
//! - we only ever *send* our own lines — never a reaction to an incoming
//!   bot message;
//! - Telegram echoes our own sends back to us, so we ignore `PTUN` messages
//!   whose sender is *our own* bot;
//! - we never auto-reply to incoming bot messages;
//! - the watcher task owns the `getUpdates` cursor and the classification
//!   stream — nothing outside it ever consumes updates (see
//!   [`TelegramActor`](crate::telegram_actor::TelegramActor)).

use std::net::SocketAddr;
use std::time::Duration;

use anyhow::Context;
use serde::Deserialize;
use tracing::{debug, info, warn};

use crate::config::TelegramConfig;
use crate::role::Role;

/// Marker line format shared with the peer: `PTUN v1 <ip:port>` — the
/// legacy (v1.0) announcement, still accepted on receive.
const PAYLOAD_PREFIX: &str = "PTUN v1 ";

/// Marker line format for ordered announcements (v1.2): `PTUN v2 <epoch>
/// <seq> <ip:port>`. `epoch` is a random non-zero u32 identifying this run
/// of the process; `seq` counts announcements within the run. Sent by
/// default; `PTUN v1` remains the fallback for legacy peers.
const PAYLOAD_V2_PREFIX: &str = "PTUN v2 ";

/// Marker line for the "I'm up, come find me" readiness handshake that must
/// complete before either side announces an address (watched via
/// [`TelegramEvent::PeerReady`](crate::telegram_actor::TelegramEvent::PeerReady)).
const READY_PREFIX: &str = "PTUN READY ";

/// Marker line for the role declaration (v1.1), sent right after READY.
const ROLE_PREFIX: &str = "PTUN ROLE ";

/// Marker line for the graceful-quit signal the peer sends before it exits:
/// `PTUN BYE <secret>`. Lets the *other* side know the peer is going away
/// (rather than discovering it only via a dropped connection or a READY
/// timeout), and re-establish promptly when the peer comes back.
const BYE_PREFIX: &str = "PTUN BYE ";

/// Marker line for the re-negotiation signal sent when this side is about to
/// enter its retry/backoff phase (tunnel dropped or a punch/QUIC failure):
/// `PTUN RENEGOTIATE <secret>`. Lets the peer wake its own backoff and
/// re-enter the attempt in the same window, instead of waiting out an
/// independent jittered backoff.
const RENEGOTIATE_PREFIX: &str = "PTUN RENEGOTIATE ";
/// How long after the READY handshake we keep listening for a late `PTUN
/// ROLE` line before concluding the peer is legacy (v1) and falling back to
/// the IP-derived role.
pub(crate) const ROLE_GRACE_SECS: u64 = 2;

/// How long the handshake waits for the peer bot's `PTUN READY` line before
/// giving up (falling back to the manual address prompt).
pub(crate) const READY_TIMEOUT_SECS: u64 = 60;

/// A `PTUN READY` line older than this is ignored: it belongs to a previous
/// run of the peer, and acting on it would let us STUN + punch toward a peer
/// that is not actually listening. Ten minutes comfortably covers two
/// machines being started a few minutes apart.
const MAX_READY_AGE_SECS: i64 = 600;

/// `getUpdates` long-poll window. Telegram holds the request up to 50 s; a
/// shorter window means the exchange loop wakes more often, so user aborts
/// (Ctrl-C / `q` in the TUI) take effect within seconds instead of up to
/// 30.
pub(crate) const GET_UPDATES_TIMEOUT_SECS: u64 = 10;

/// A `PTUN` announcement older than this is ignored as stale: the NAT
/// mapping it refers to is almost certainly gone, so acting on it would only
/// burn the punch timeout. (Ten minutes comfortably covers two machines being
/// started a few minutes apart while staying well under typical NAT
/// idle-timeout × keep-alive windows.)
const MAX_ADDR_AGE_SECS: i64 = 600;

/// Base URL of the Bot API. Overridable via `PTUN_TELEGRAM_API_BASE` for
/// tests against a mock server (e.g. `http://127.0.0.1:8931`).
///
/// Normalized to have NO trailing slash: the endpoint is built as
/// `{base}/bot{token}/{method}`.
fn api_base() -> String {
    let base = std::env::var("PTUN_TELEGRAM_API_BASE")
        .unwrap_or_else(|_| "https://api.telegram.org".to_string());
    base.trim_end_matches('/').to_string()
}

/// Errors from the Telegram signaling exchange.
#[derive(Debug, thiserror::Error)]
pub enum TelegramError {
    #[error("Telegram API request failed: {0}")]
    Request(String),
    #[error("Telegram API returned ok=false: {0}")]
    Api(String),
}

/// A peer-originated signal line — distinct from the protocol lines
/// (READY / ROLE / address) the harness consumes. Returned by
/// [`Telegram::classify_signal`] for `PTUN BYE` / `PTUN RENEGOTIATE` /
/// fresh `PTUN READY` lines; [`TelegramEvent`](crate::telegram_actor::TelegramEvent)
/// maps it onto the supervisor's event stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SignalKind {
    /// The peer is exiting gracefully (`PTUN BYE <secret>`).
    Bye,
    /// The peer is re-establishing (`PTUN RENEGOTIATE <secret>`).
    Renegotiate,
    /// The peer is back up (fresh `PTUN READY <secret>`).
    PeerUp,
}

/// Current Unix time in seconds — the classifiers compare message `date`
/// against it.
fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Handle for the bot-to-bot signaling exchange.
///
/// **One instance, one owner:** the `TelegramActor`'s watcher task owns this
/// struct and is the only consumer of the `getUpdates` stream (cursor,
/// pending classification, and all I/O). The struct itself is a plain,
/// synchronous-ish value: the sends it exposes are fire-and-forget HTTP calls
/// with no cursor state, and the reads go through [`fetch_updates`](Self::fetch_updates)
/// with an explicit offset.
pub struct Telegram {
    client: reqwest::Client,
    token: String,
    /// User id of the peer's bot (the `chat_id` we send to).
    peer_bot_id: i64,
    /// Our own bot's numeric id (from `getMe`), so incoming echoes of our own
    /// sends can be recognized and ignored.
    own_bot_id: Option<i64>,
    /// Random non-zero u32 identifying this run of the process — the epoch
    /// half of the `PTUN v2 <epoch> <seq> <addr>` line. A restart draws a
    /// fresh one, so the receiver can tell "the peer restarted" from "the
    /// peer re-announced".
    boot_epoch: u32,
    /// Announcement counter within this run — the seq half of the v2 line.
    /// Monotonic; every `PTUN v2` send (initial announce, re-announce,
    /// heartbeat, retry) takes the next value, so the receiver can order
    /// lines even when Telegram delivers them out of order.
    announce_seq: std::sync::atomic::AtomicU32,
}

impl Telegram {
    /// Build a signaling handle and identify our own bot (`getMe`).
    /// `cfg.peer_bot_id` is the numeric id of the other party's bot (a bot's
    /// own id is what `getMe.id` returns).
    pub async fn init(cfg: &TelegramConfig) -> anyhow::Result<Self> {
        let token = cfg.token.trim().to_string();
        anyhow::ensure!(
            !token.is_empty(),
            "config: `[telegram].token` must not be empty"
        );
        let client = reqwest::Client::builder()
            // The long poll can be held ~10 s by the server; allow generous
            // read time, no overall request timeout.
            .read_timeout(Duration::from_secs(GET_UPDATES_TIMEOUT_SECS + 30))
            .build()
            .context("building HTTPS client for api.telegram.org")?;
        let tg = Self {
            client,
            token,
            peer_bot_id: cfg.peer_bot_id,
            own_bot_id: None,
            // Replaced with the real epoch in `init` once the handle is
            // complete; 0 is the "legacy" sentinel and never sent.
            boot_epoch: 0,
            announce_seq: std::sync::atomic::AtomicU32::new(0),
        };
        let own_bot_id = tg.fetch_own_bot_id().await?;
        // Epoch 0 is the "legacy line" sentinel on the receiver side, so
        // this run's epoch must never be 0.
        let boot_epoch = loop {
            let e = rand::random::<u32>();
            if e != 0 {
                break e;
            }
        };
        Ok(Self {
            own_bot_id: Some(own_bot_id),
            boot_epoch,
            announce_seq: std::sync::atomic::AtomicU32::new(0),
            ..tg
        })
    }

    /// Our own bot's numeric id (resolved once at construction).
    /// Callers that ran [`init`](Self::init) can rely on this being `Some`.
    pub fn own_bot_id(&self) -> Option<i64> {
        self.own_bot_id
    }

    /// Resolve our own bot's numeric id (`getMe`). Kept as an async method so
    /// `init` can reuse it without a network round-trip on every call.
    async fn fetch_own_bot_id(&self) -> anyhow::Result<i64> {
        // `getMe`'s result is a bare object, so parse it straight rather than
        // through the typed envelope (avoids a `Default` requirement).
        let base = api_base();
        let url = format!("{base}/bot{}/getMe", self.token);
        let resp = self
            .client
            .post(&url)
            .send()
            .await
            .map_err(|e| TelegramError::Request(format!("getMe: {e}")))?;
        let raw = resp.text().await.unwrap_or_default();
        let id: i64 = serde_json::from_str::<serde_json::Value>(&raw)
            .ok()
            .and_then(|v| v["result"]["id"].as_i64())
            .ok_or_else(|| anyhow::anyhow!("getMe returned no result.id (raw={raw})"))?;
        debug!(bot_id = id, "identified our own bot");
        Ok(id)
    }

    /// Send our `PTUN ROLE <client|server>` line (v1.1), right after READY.
    /// A legacy peer simply ignores the unknown line.
    pub async fn send_role(&self, role: Role) -> anyhow::Result<()> {
        let text = format!("{ROLE_PREFIX}{role}");
        let chat_id = self.peer_bot_id.to_string();
        let fields: [(&str, &str); 2] = [("chat_id", &chat_id), ("text", &text)];
        self.call_with::<serde_json::Value>("sendMessage", &fields)
            .await
            .with_context(|| {
                format!(
                    "sending our PTUN ROLE line to peer bot {} — is Bot-to-Bot Communication \
                     Mode enabled for BOTH bots in @BotFather?",
                    self.peer_bot_id
                )
            })?;
        info!(peer_bot_id = self.peer_bot_id, line = %text, "sent PTUN ROLE");
        Ok(())
    }

    /// Send our `PTUN READY <secret>` line — the readiness handshake.
    ///
    /// Sent at startup, before STUN. The peer's own READY (and optional ROLE
    /// line) is observed by the watcher and surfaced as
    /// [`TelegramEvent::PeerReady`](crate::telegram_actor::TelegramEvent::PeerReady)
    /// / `PeerRole`.
    pub async fn send_ready(&self, secret: &str) -> anyhow::Result<()> {
        let text = format!("{READY_PREFIX}{}", secret.trim());
        let chat_id = self.peer_bot_id.to_string();
        let fields: [(&str, &str); 2] = [("chat_id", &chat_id), ("text", &text)];
        self.call_with::<serde_json::Value>("sendMessage", &fields)
            .await
            .context("sending our PTUN READY line to the peer bot")?;
        info!(peer_bot_id = self.peer_bot_id, "sent PTUN READY");
        Ok(())
    }

    /// Announce our address to the peer bot as an ordered `PTUN v2
    /// <epoch> <seq> <addr>` line.
    ///
    /// Send this *after* the readiness handshake succeeded — i.e. once we
    /// know the peer is up. The protocol is: each side sends its own
    /// announcement to the peer bot; each side waits for the peer's line as
    /// a [`TelegramEvent::PeerAddress`](crate::telegram_actor::TelegramEvent::PeerAddress).
    /// Every send takes the next `seq`, so the receiver can reject delayed
    /// or reordered lines instead of letting the oldest arrival win.
    pub async fn send_announce(&self, own_addr: SocketAddr) -> anyhow::Result<()> {
        let seq = self
            .announce_seq
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            + 1;
        let text = format!("{PAYLOAD_V2_PREFIX}{} {seq} {own_addr}", self.boot_epoch);
        let chat_id = self.peer_bot_id.to_string();
        let fields: [(&str, &str); 2] = [("chat_id", &chat_id), ("text", &text)];
        self.call_with::<serde_json::Value>("sendMessage", &fields)
            .await
            .with_context(|| {
                format!(
                    "sending our address to peer bot {} — is Bot-to-Bot Communication \
                     Mode enabled for BOTH bots in @BotFather? Is `[telegram].peer_bot_id` \
                     the peer bot's numeric id?",
                    self.peer_bot_id
                )
            })?;
        info!(peer_bot_id = self.peer_bot_id, %own_addr, "sent our address to peer bot");
        Ok(())
    }

    /// Send our `PTUN BYE <secret>` line (graceful quit).
    ///
    /// Fire-and-forget: the caller must never block a quit path on a slow
    /// network, so failures here are logged, never propagated.
    pub async fn send_bye(&self, secret: &str) -> anyhow::Result<()> {
        let text = format!("{BYE_PREFIX}{}", secret.trim());
        let chat_id = self.peer_bot_id.to_string();
        let fields: [(&str, &str); 2] = [("chat_id", &chat_id), ("text", &text)];
        self.call_with::<serde_json::Value>("sendMessage", &fields)
            .await
            .context("sending our PTUN BYE line to the peer bot")?;
        info!(
            peer_bot_id = self.peer_bot_id,
            "sent PTUN BYE (graceful quit)"
        );
        Ok(())
    }

    /// Send our `PTUN RENEGOTIATE <secret>` line (about to re-establish).
    ///
    /// Fire-and-forget like [`send_bye`](Self::send_bye): both sides
    /// independently backoff between attempts, and this line is how we ask
    /// the peer to wake its own backoff and re-enter the attempt in the same
    /// window. Errors are logged, never propagated — the retry loop must not
    /// fail because the signal could not be delivered.
    pub async fn send_renegotiate(&self, secret: &str) -> anyhow::Result<()> {
        let text = format!("{RENEGOTIATE_PREFIX}{}", secret.trim());
        let chat_id = self.peer_bot_id.to_string();
        let fields: [(&str, &str); 2] = [("chat_id", &chat_id), ("text", &text)];
        self.call_with::<serde_json::Value>("sendMessage", &fields)
            .await
            .context("sending our PTUN RENEGOTIATE line to the peer bot")?;
        info!(peer_bot_id = self.peer_bot_id, "sent PTUN RENEGOTIATE");
        Ok(())
    }

    /// Classify one incoming message as a [`Classified`](crate::telegram_actor::Classified)
    /// — the classified line the watcher acts on. Fresh, secret-matching lines:
    ///
    /// - `PTUN BYE` / `PTUN RENEGOTIATE` → `Classified::Event(PeerBye / PeerRenegotiate)`
    /// - `PTUN READY` → `Classified::Event(PeerReady)` (the peer is back up)
    /// - `PTUN ROLE` → `Classified::Event(PeerRole)` (the peer declared its role — v1.1)
    /// - `PTUN v2 <epoch> <seq> <addr>` → `Classified::Announce` (ordered announcement)
    /// - `PTUN v1 <addr>` → `Classified::Announce` (legacy, unordered)
    ///
    /// Own echoes, non-bot senders, unexpected senders and stale lines are
    /// ignored, exactly like the existing classify_* checks. Returns `None`
    /// for protocol lines and garbage.
    pub(crate) fn classify_event(
        &self,
        msg: &UpdateMessage,
        own_id: i64,
        secret: &str,
    ) -> Option<crate::telegram_actor::Classified> {
        let text = msg.message.text.as_deref()?;
        let trimmed = text.trim();
        if trimmed.starts_with(BYE_PREFIX) || trimmed.starts_with(RENEGOTIATE_PREFIX) {
            let sig = self.classify_signal(msg, own_id, secret)?;
            return Some(crate::telegram_actor::Classified::Event(match sig {
                SignalKind::Bye => crate::telegram_actor::TelegramEvent::PeerBye,
                SignalKind::Renegotiate => crate::telegram_actor::TelegramEvent::PeerRenegotiate,
                SignalKind::PeerUp => crate::telegram_actor::TelegramEvent::PeerReady,
            }));
        }
        if trimmed.starts_with(READY_PREFIX) {
            return self.classify_ready(msg, own_id, secret).then_some(
                crate::telegram_actor::Classified::Event(
                    crate::telegram_actor::TelegramEvent::PeerReady,
                ),
            );
        }
        if trimmed.starts_with(ROLE_PREFIX) {
            return self.classify_role(msg, own_id).map(|role| {
                crate::telegram_actor::Classified::Event(
                    crate::telegram_actor::TelegramEvent::PeerRole(role),
                )
            });
        }
        if trimmed.starts_with(PAYLOAD_V2_PREFIX) {
            return self
                .classify_announce_v2(msg, own_id)
                .map(crate::telegram_actor::Classified::Announce);
        }
        if trimmed.starts_with(PAYLOAD_PREFIX) {
            return self
                .classify_announce(msg, own_id)
                .map(crate::telegram_actor::Classified::Announce);
        }
        None
    }

    /// Classify one incoming BYE / RENEGOTIATE / stale-READY line as a peer
    /// signal. Own echoes, non-bot senders, unexpected senders and stale
    /// lines are ignored. Returns `None` for anything else.
    fn classify_signal(
        &self,
        msg: &UpdateMessage,
        own_id: i64,
        secret: &str,
    ) -> Option<SignalKind> {
        let text = msg.message.text.as_deref()?;
        let trimmed = text.trim();
        let is_bye = trimmed.starts_with(BYE_PREFIX);
        let is_renegotiate = trimmed.starts_with(RENEGOTIATE_PREFIX);
        let is_ready = trimmed.starts_with(READY_PREFIX);
        let signal = if is_bye || is_renegotiate {
            let (prefix, kind) = if is_bye {
                (BYE_PREFIX, SignalKind::Bye)
            } else {
                (RENEGOTIATE_PREFIX, SignalKind::Renegotiate)
            };
            let body = trimmed.strip_prefix(prefix)?;
            if body.trim() != secret {
                warn!("ignoring PTUN line with a mismatched secret");
                return None;
            }
            kind
        } else if is_ready {
            let body = trimmed.strip_prefix(READY_PREFIX)?;
            if body.trim() != secret {
                return None;
            }
            SignalKind::PeerUp
        } else {
            return None;
        };
        // Sender + staleness checks, identical to the other classifiers.
        let from_id = msg.message.from.as_ref().map(|f| f.id)?;
        let chat_from = msg.message.from.as_ref().unwrap();
        if from_id == own_id {
            return None; // own echo
        }
        if !chat_from.is_bot {
            return None; // non-bot sender (e.g. a human in the chat)
        }
        if from_id != self.peer_bot_id {
            warn!("ignoring PTUN signal line from unexpected sender {from_id}");
            return None;
        }
        if msg.message.date > 0 {
            let age = now_secs() - msg.message.date;
            if age > MAX_READY_AGE_SECS {
                warn!("ignoring stale PTUN signal line (older than {MAX_READY_AGE_SECS}s)");
                return None;
            }
        }
        Some(signal)
    }

    fn classify_role(&self, msg: &UpdateMessage, own_id: i64) -> Option<Role> {
        let text = msg.message.text.as_deref()?;
        let body = text.trim().strip_prefix(ROLE_PREFIX)?;
        let role = Role::parse(body)?;
        let from = msg.message.from.as_ref()?;
        if from.id == own_id || !from.is_bot {
            return None;
        }
        if from.id != self.peer_bot_id {
            warn!(
                sender = from.id,
                "ignoring PTUN ROLE message from unexpected sender"
            );
            return None;
        }
        // Staleness: a ROLE line from a previous run of the peer is not a
        // declaration for *this* run. A missing date (0, synthetic test
        // messages) is accepted, like everywhere else.
        if msg.message.date > 0 {
            let age = now_secs() - msg.message.date;
            if age > MAX_READY_AGE_SECS {
                warn!(
                    age_secs = age,
                    "ignoring stale PTUN ROLE line (older than {MAX_READY_AGE_SECS}s)"
                );
                return None;
            }
        }
        Some(role)
    }

    /// If this message is a *fresh* `PTUN READY <secret>` line from the peer
    /// bot (matching secret, younger than [`MAX_READY_AGE_SECS`]), return
    /// true. Own-bot echoes, other senders, mismatched/missing secrets and
    /// stale lines are ignored.
    fn classify_ready(&self, msg: &UpdateMessage, own_id: i64, secret: &str) -> bool {
        let Some(text) = msg.message.text.as_deref() else {
            return false;
        };
        let Some(body) = text.trim().strip_prefix(READY_PREFIX) else {
            return false;
        };
        let Some(from) = msg.message.from.as_ref() else {
            return false;
        };
        if from.id == own_id || !from.is_bot {
            return false;
        }
        if from.id != self.peer_bot_id {
            warn!(
                sender = from.id,
                "ignoring PTUN READY message from unexpected sender"
            );
            return false;
        }
        // The secret must match exactly: this is what distinguishes "the peer
        // is up right now" from a stray line in the chat.
        if body.trim() != secret {
            warn!("ignoring PTUN READY line with a mismatched secret");
            return false;
        }
        // Staleness: a READY line from a previous run of the peer (before the
        // process that is actually listening started) is not proof of
        // readiness. A missing date (0, synthetic test messages) is accepted.
        if msg.message.date > 0 {
            let age = now_secs() - msg.message.date;
            if age > MAX_READY_AGE_SECS {
                warn!(
                    age_secs = age,
                    "ignoring stale PTUN READY line (older than {MAX_READY_AGE_SECS}s)"
                );
                return false;
            }
        }
        true
    }

    /// If this message is a *fresh* `PTUN v1 <addr>` line from the peer bot,
    /// return it as a legacy (unordered) announcement — `epoch: 0`,
    /// `seq: 0`. Own-bot echoes, other senders, malformed payloads and stale
    /// announcements are ignored (loop prevention — we never reply to bot
    /// messages).
    fn classify_announce(
        &self,
        msg: &UpdateMessage,
        own_id: i64,
    ) -> Option<crate::telegram_actor::PeerAnnounce> {
        let text = msg.message.text.as_deref()?;
        let body = text.trim().strip_prefix(PAYLOAD_PREFIX)?;
        if !self.peer_sender_is_fresh(msg, own_id) {
            return None;
        }
        match crate::cli::parse_peer_addr(body) {
            Ok(addr) => Some(crate::telegram_actor::PeerAnnounce {
                epoch: 0,
                seq: 0,
                date: msg.message.date,
                addr,
            }),
            Err(e) => {
                warn!(text, error = %e, "ignoring malformed PTUN payload");
                None
            }
        }
    }

    /// If this message is a *fresh* `PTUN v2 <epoch> <seq> <addr>` line from
    /// the peer bot, return the ordered announcement. Malformed bodies, an
    /// epoch of 0 (reserved as the legacy sentinel), own-bot echoes, other
    /// senders and stale lines are ignored.
    fn classify_announce_v2(
        &self,
        msg: &UpdateMessage,
        own_id: i64,
    ) -> Option<crate::telegram_actor::PeerAnnounce> {
        let text = msg.message.text.as_deref()?;
        let body = text.trim().strip_prefix(PAYLOAD_V2_PREFIX)?;
        let mut it = body.split_whitespace();
        let parsed: Option<(u32, u32, &str)> = match (it.next(), it.next(), it.next(), it.next()) {
            (Some(epoch_s), Some(seq_s), Some(addr_s), None) => {
                match (epoch_s.parse::<u32>(), seq_s.parse::<u32>()) {
                    (Ok(epoch), Ok(seq)) => Some((epoch, seq, addr_s)),
                    _ => {
                        warn!(text, "ignoring malformed PTUN v2 line (bad epoch/seq)");
                        None
                    }
                }
            }
            _ => {
                warn!(text, "ignoring malformed PTUN v2 line (bad shape)");
                None
            }
        };
        let (epoch, seq, addr_s) = parsed?;
        if epoch == 0 {
            // 0 is the legacy sentinel on the receive side — a v2 line
            // claiming it would collide with unordered legacy records.
            warn!(text, "ignoring PTUN v2 line with reserved epoch 0");
            return None;
        }
        if !self.peer_sender_is_fresh(msg, own_id) {
            return None;
        }
        match crate::cli::parse_peer_addr(addr_s) {
            Ok(addr) => Some(crate::telegram_actor::PeerAnnounce {
                epoch,
                seq,
                date: msg.message.date,
                addr,
            }),
            Err(e) => {
                warn!(text, error = %e, "ignoring malformed PTUN v2 payload");
                None
            }
        }
    }

    /// Sender + staleness gate shared by both announcement classifiers:
    /// the sender must be the peer bot (never our own echo, never a
    /// non-bot, never a stranger), and a real `date` older than
    /// [`MAX_ADDR_AGE_SECS`] marks the line as belonging to a previous run
    /// whose NAT mapping is gone. A missing date (0 — synthetic test
    /// messages) is treated as "unknown age" and accepted rather than
    /// deadlocking the exchange.
    fn peer_sender_is_fresh(&self, msg: &UpdateMessage, own_id: i64) -> bool {
        // Only trust the payload from the *peer* bot, never our own echo.
        let Some(from) = msg.message.from.as_ref() else {
            return false;
        };
        if from.id == own_id || !from.is_bot {
            debug!("ignoring non-peer message in the signaling chat");
            return false;
        }
        if from.id != self.peer_bot_id {
            warn!(
                sender = from.id,
                "ignoring PTUN message from unexpected sender"
            );
            return false;
        }
        if msg.message.date > 0 {
            let age = now_secs() - msg.message.date;
            if age > MAX_ADDR_AGE_SECS {
                warn!(
                    age_secs = age,
                    "ignoring stale PTUN announcement (older than {MAX_ADDR_AGE_SECS}s)"
                );
                return false;
            }
        }
        true
    }

    /// Test-only view of the legacy classifier (address only), mirroring the
    /// strip-prefix logic of [`classify_announce`](Self::classify_announce).
    #[cfg(test)]
    fn classify(&self, msg: &UpdateMessage, own_id: i64) -> Option<SocketAddr> {
        self.classify_announce(msg, own_id).map(|a| a.addr)
    }

    /// Drain the pending update backlog and return the cursor to start from
    /// (one past the highest drained `update_id`; 0 when the queue was
    /// already empty).
    ///
    /// `getUpdates` re-delivers every *unacknowledged* update to a fresh
    /// consumer — starting the watcher at offset 0 would feed it `PTUN`
    /// lines from before this run (old addresses from a previous session,
    /// still inside the per-line staleness gate) and let them clobber the
    /// peer-address registry. Draining skips them; anything genuinely new
    /// still arrives afterwards with a higher `update_id`. Bounded to a few
    /// rounds so a pathological queue can't stall startup.
    pub(crate) async fn drain_backlog(&self) -> anyhow::Result<i64> {
        const MAX_ROUNDS: usize = 5;
        let mut cursor = 0i64;
        for _ in 0..MAX_ROUNDS {
            let msgs = self.fetch_updates(cursor, 0).await?;
            if msgs.is_empty() {
                break;
            }
            let mut next = cursor;
            for m in &msgs {
                if m.update_id + 1 > next {
                    next = m.update_id + 1;
                }
            }
            if next == cursor {
                // No progress (shouldn't happen with monotonic ids) — stop
                // rather than spin.
                break;
            }
            cursor = next;
        }
        Ok(cursor)
    }

    /// Long-poll `getUpdates` with an explicit offset (one past the highest
    /// `update_id` consumed). Pure I/O — the watcher task owns the offset
    /// and every [`Self::classify_event`] call.
    pub(crate) async fn fetch_updates(
        &self,
        offset: i64,
        timeout_secs: u64,
    ) -> Result<Vec<UpdateMessage>, TelegramError> {
        let timeout = timeout_secs.to_string();
        let offset_s = offset.to_string();
        // `result` of `getUpdates` is the array itself, so `T` is the vec.
        let updates = self
            .call_with::<Vec<UpdateMessage>>(
                "getUpdates",
                &[("timeout", timeout.as_str()), ("offset", offset_s.as_str())],
            )
            .await?;
        debug!(count = updates.len(), offset, "getUpdates returned updates");
        Ok(updates)
    }

    async fn call_with<T>(&self, method: &str, fields: &[(&str, &str)]) -> Result<T, TelegramError>
    where
        T: for<'de> Deserialize<'de> + Default,
    {
        // Build an absolute URL so reqwest targets the right host (its
        // relative-path handling would otherwise drop the scheme).
        let base = api_base();
        let url = format!("{base}/bot{}/{method}", self.token);
        let mut form = Vec::with_capacity(fields.len());
        for (k, v) in fields {
            form.push((k.to_string(), v.to_string()));
        }
        let resp = self
            .client
            .post(&url)
            .form(&form)
            .send()
            .await
            .map_err(|e| TelegramError::Request(format!("{method}: {e}")))?;
        let status = resp.status();
        let raw = resp.text().await.unwrap_or_default();
        debug!(method, status = status.as_u16(), "telegram API call");
        // Parse the envelope as a plain `Value` and extract fields manually.
        // This sidesteps a serde-derive codegen bug in this toolchain where a
        // generic `ApiEnvelope<T>` struct's derived `Deserialize` mis-parses
        // the `ok`/`result` fields (reporting "expected a boolean" at the
        // position of `result`). Manual extraction is unambiguous.
        let value: serde_json::Value = serde_json::from_str(&raw).map_err(|e| {
            TelegramError::Request(format!("{method}: bad JSON: {e} (status {status})"))
        })?;
        let ok = value.get("ok").and_then(|v| v.as_bool()).unwrap_or(false);
        if !ok {
            let reason = value
                .get("description")
                .and_then(|v| v.as_str())
                .unwrap_or("(no description)")
                .to_string();
            return Err(TelegramError::Api(format!("{method}: {reason}")));
        }
        let result = value
            .get("result")
            .cloned()
            .unwrap_or(serde_json::Value::Null);
        T::deserialize(result)
            .map_err(|e| TelegramError::Request(format!("{method}: bad result: {e}")))
    }
}

/// One entry of `getUpdates` that carries a private message. We ignore every
/// field we don't need; unknown top-level update types are dropped by serde.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct UpdateMessage {
    #[serde(default)]
    pub(crate) update_id: i64,
    #[serde(default)]
    message: Message,
}

#[derive(Debug, Default, Clone, Deserialize)]
pub(crate) struct Message {
    #[serde(default)]
    from: Option<ChatUser>,
    #[serde(default)]
    text: Option<String>,
    /// Unix timestamp (seconds) when Telegram delivered the message; 0 for
    /// synthetic test messages (treated as "unknown age" — accepted).
    #[serde(default)]
    date: i64,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ChatUser {
    id: i64,
    #[serde(default)]
    is_bot: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Build a synthetic `getUpdates` entry for `classify` tests.
    fn msg(from_id: i64, is_bot: bool, text: &str) -> UpdateMessage {
        UpdateMessage {
            update_id: 0,
            message: Message {
                from: Some(ChatUser {
                    id: from_id,
                    is_bot,
                }),
                text: text.to_string().into(),
                date: 0, // unknown age -> accepted, like a dateless test message
            },
        }
    }

    /// A `Telegram` with a fixed peer-bot id, for `classify` tests. No HTTP
    /// calls happen in `classify`, so the token is irrelevant.
    fn tg_for_test(peer_bot_id: i64) -> Telegram {
        Telegram {
            client: reqwest::Client::new(),
            token: "test-token".into(),
            peer_bot_id,
            own_bot_id: Some(1001),
            boot_epoch: 77,
            announce_seq: std::sync::atomic::AtomicU32::new(0),
        }
    }

    /// A `getUpdates` entry with an explicit `date` (unix seconds).
    fn msg_at(from_id: i64, is_bot: bool, text: &str, date: i64) -> UpdateMessage {
        UpdateMessage {
            update_id: 0,
            message: Message {
                from: Some(ChatUser {
                    id: from_id,
                    is_bot,
                }),
                text: text.to_string().into(),
                date,
            },
        }
    }

    #[test]
    fn payload_is_well_formed() {
        let own = "1.2.3.4:1234".parse::<SocketAddr>().unwrap();
        let line = format!("{PAYLOAD_PREFIX}{own}");
        assert_eq!(line, "PTUN v1 1.2.3.4:1234");
        let v2 = format!("{PAYLOAD_V2_PREFIX}77 3 {own}");
        assert_eq!(v2, "PTUN v2 77 3 1.2.3.4:1234");
    }

    // ---- PTUN v2 (ordered announcements) ---------------------------------

    #[test]
    fn classify_v2_accepts_peer_line() {
        let tg = tg_for_test(9001);
        let m = msg(9001, true, "PTUN v2 77 3 10.1.2.3:4321");
        let ann = tg.classify_announce_v2(&m, 1001).expect("v2 line accepted");
        assert_eq!(ann.epoch, 77);
        assert_eq!(ann.seq, 3);
        assert_eq!(ann.date, 0); // dateless test message — unknown age
        assert_eq!(ann.addr, "10.1.2.3:4321".parse().unwrap());
    }

    #[test]
    fn classify_v2_rejects_malformed_and_reserved() {
        let tg = tg_for_test(9001);
        // Bad shape: missing fields / trailing junk.
        assert!(
            tg.classify_announce_v2(&msg(9001, true, "PTUN v2 77 3"), 1001)
                .is_none()
        );
        // Trailing junk (4 tokens — the address must be the last field).
        assert!(
            tg.classify_announce_v2(&msg(9001, true, "PTUN v2 77 3 1.2.3.4:5 extra"), 1001)
                .is_none()
        );
        // Non-numeric epoch/seq.
        assert!(
            tg.classify_announce_v2(&msg(9001, true, "PTUN v2 xx 3 1.2.3.4:5"), 1001)
                .is_none()
        );
        // Epoch 0 is the legacy sentinel — a v2 line may not claim it.
        assert!(
            tg.classify_announce_v2(&msg(9001, true, "PTUN v2 0 1 1.2.3.4:5"), 1001)
                .is_none()
        );
        // Bad address.
        assert!(
            tg.classify_announce_v2(&msg(9001, true, "PTUN v2 77 1 nope"), 1001)
                .is_none()
        );
        // Own echo / stranger sender.
        assert!(
            tg.classify_announce_v2(&msg(1001, true, "PTUN v2 77 1 1.2.3.4:5"), 1001)
                .is_none()
        );
        assert!(
            tg.classify_announce_v2(&msg(7777, true, "PTUN v2 77 1 1.2.3.4:5"), 1001)
                .is_none()
        );
    }

    #[test]
    fn classify_v2_rejects_stale_line() {
        let tg = tg_for_test(9001);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let m = msg_at(9001, true, "PTUN v2 77 1 10.1.2.3:4321", now - 3600);
        assert!(tg.classify_announce_v2(&m, 1001).is_none());
    }

    #[test]
    fn classify_v1_legacy_still_accepted() {
        let tg = tg_for_test(9001);
        let m = msg(9001, true, "PTUN v1 10.1.2.3:4321");
        let ann = tg
            .classify_announce(&m, 1001)
            .expect("legacy line accepted");
        assert_eq!(ann.epoch, 0);
        assert_eq!(ann.seq, 0);
        assert_eq!(ann.addr, "10.1.2.3:4321".parse().unwrap());
    }

    #[test]
    fn classify_event_routes_v2_to_announce() {
        let tg = tg_for_test(9001);
        let m = msg(9001, true, "PTUN v2 77 3 10.1.2.3:4321");
        match tg.classify_event(&m, 1001, "shared-secret") {
            Some(crate::telegram_actor::Classified::Announce(ann)) => {
                assert_eq!(ann.epoch, 77);
                assert_eq!(ann.seq, 3);
            }
            other => panic!("expected an Announce classification, got {other:?}"),
        }
    }

    /// `classify` lives on `Telegram`, which needs a token to construct. Test
    /// the parse path through `cli::parse_peer_addr` instead, mirroring the
    /// strip-prefix logic.
    #[test]
    fn payload_round_trips_through_parser() {
        let own = "[2001:db8::7]:4433".parse::<SocketAddr>().unwrap();
        let line = format!("{PAYLOAD_PREFIX}{own}");
        let body = line.strip_prefix(PAYLOAD_PREFIX).unwrap();
        assert_eq!(crate::cli::parse_peer_addr(body).unwrap(), own);
    }

    #[test]
    fn rejects_garbage_payload() {
        assert!(crate::cli::parse_peer_addr("nope").is_err());
        assert!(crate::cli::parse_peer_addr("").is_err());
    }

    /// The full envelope (as `call_with` parses it) must deserialize a
    /// `getUpdates` array. Guards against the `Default`-bound regression.
    /// The `getUpdates` result array must deserialize into `UpdateMessage`s.
    #[test]
    fn parses_get_updates_result() {
        let raw = r#"[{"update_id": 8, "message": {"message_id": 3, "from": {"id": 1001, "is_bot": true, "username": "own_bot"}, "chat": {"id": 9001, "type": "private"}, "text": "PTUN v1 1.2.3.4:5"}}, {"update_id": 9, "message": {"from": {"id": 9001, "is_bot": true}, "text": "PTUN v1 2.3.4.5:6"}}]"#;
        let updates: Vec<UpdateMessage> =
            serde_json::from_str(raw).expect("getUpdates result deserializes");
        assert_eq!(updates.len(), 2);
        assert_eq!(updates[0].message.from.as_ref().map(|f| f.id), Some(1001));
    }

    #[test]
    fn classify_accepts_peer_payload() {
        let tg = tg_for_test(9001);
        let own_id = 1001;
        let m = msg(9001, true, "PTUN v1 10.1.2.3:4321");
        assert_eq!(
            tg.classify(&m, own_id),
            Some("10.1.2.3:4321".parse().unwrap())
        );
    }

    #[test]
    fn classify_ignores_own_echo() {
        let tg = tg_for_test(9001);
        let own_id = 1001;
        // Telegram echoes our own sends back; sender == own_id → ignore.
        let m = msg(1001, true, "PTUN v1 10.1.2.3:4321");
        assert_eq!(tg.classify(&m, own_id), None);
    }

    #[test]
    fn classify_ignores_unexpected_sender() {
        let tg = tg_for_test(9001);
        let own_id = 1001;
        // A third bot in the chat (e.g. the user's other bot) must not
        // be mistaken for the peer.
        let m = msg(7777, true, "PTUN v1 10.1.2.3:4321");
        assert_eq!(tg.classify(&m, own_id), None);
    }

    #[test]
    fn classify_ignores_non_bot_and_garbage() {
        let tg = tg_for_test(9001);
        let own_id = 1001;
        assert_eq!(
            tg.classify(&msg(9001, false, "PTUN v1 10.1.2.3:4321"), own_id),
            None
        );
        assert_eq!(tg.classify(&msg(9001, true, "hello there"), own_id), None);
        assert_eq!(
            tg.classify(&msg(9001, true, "PTUN v1 not-an-addr"), own_id),
            None
        );
    }

    #[test]
    fn classify_accepts_fresh_peer_payload() {
        let tg = tg_for_test(9001);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let m = msg_at(9001, true, "PTUN v1 10.1.2.3:4321", now - 5);
        assert_eq!(
            tg.classify(&m, 1001),
            Some("10.1.2.3:4321".parse().unwrap())
        );
    }

    #[test]
    fn classify_rejects_stale_peer_payload() {
        let tg = tg_for_test(9001);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        // An hour-old announcement: the NAT mapping is long gone.
        let m = msg_at(9001, true, "PTUN v1 10.1.2.3:4321", now - 3600);
        assert_eq!(tg.classify(&m, 1001), None);
    }

    #[test]
    fn classify_accepts_payload_without_date() {
        // A missing `date` (0) must not deadlock the exchange.
        let tg = tg_for_test(9001);
        let m = msg_at(9001, true, "PTUN v1 10.1.2.3:4321", 0);
        assert_eq!(
            tg.classify(&m, 1001),
            Some("10.1.2.3:4321".parse().unwrap())
        );
    }

    #[test]
    fn ready_line_is_well_formed() {
        let line = format!("{READY_PREFIX}my-secret");
        assert_eq!(line, "PTUN READY my-secret");
    }

    #[test]
    fn classify_ready_accepts_peer_line() {
        let tg = tg_for_test(9001);
        let m = msg(9001, true, "PTUN READY my-secret");
        assert!(tg.classify_ready(&m, 1001, "my-secret"));
    }

    #[test]
    fn classify_ready_ignores_own_echo() {
        let tg = tg_for_test(9001);
        let m = msg(1001, true, "PTUN READY my-secret");
        assert!(!tg.classify_ready(&m, 1001, "my-secret"));
    }

    #[test]
    fn classify_ready_ignores_unexpected_sender_and_non_bot() {
        let tg = tg_for_test(9001);
        assert!(!tg.classify_ready(&msg(7777, true, "PTUN READY my-secret"), 1001, "my-secret"));
        assert!(!tg.classify_ready(&msg(9001, false, "PTUN READY my-secret"), 1001, "my-secret"));
    }

    #[test]
    fn classify_ready_rejects_mismatched_or_missing_secret() {
        let tg = tg_for_test(9001);
        assert!(!tg.classify_ready(&msg(9001, true, "PTUN READY wrong"), 1001, "my-secret"));
        assert!(!tg.classify_ready(&msg(9001, true, "PTUN READY"), 1001, "my-secret"));
        assert!(!tg.classify_ready(&msg(9001, true, "PTUN v1 1.2.3.4:5"), 1001, "my-secret"));
        assert!(!tg.classify_ready(&msg(9001, true, "hello"), 1001, "my-secret"));
    }

    #[test]
    fn classify_ready_rejects_stale_line() {
        let tg = tg_for_test(9001);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let m = msg_at(9001, true, "PTUN READY my-secret", now - 3600);
        assert!(!tg.classify_ready(&m, 1001, "my-secret"));
    }

    #[test]
    fn classify_ready_accepts_fresh_line() {
        let tg = tg_for_test(9001);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let m = msg_at(9001, true, "PTUN READY my-secret", now - 5);
        assert!(tg.classify_ready(&m, 1001, "my-secret"));
    }

    // ---- PTUN ROLE (v1.1) --------------------------------------------------

    #[test]
    fn role_line_is_well_formed() {
        assert_eq!(format!("{ROLE_PREFIX}{}", Role::Client), "PTUN ROLE client");
        assert_eq!(format!("{ROLE_PREFIX}{}", Role::Server), "PTUN ROLE server");
    }

    #[test]
    fn classify_role_accepts_peer_line() {
        let tg = tg_for_test(9001);
        let own_id = 1001;
        assert_eq!(
            tg.classify_role(&msg(9001, true, "PTUN ROLE client"), own_id),
            Some(Role::Client)
        );
        assert_eq!(
            tg.classify_role(&msg(9001, true, "PTUN ROLE server"), own_id),
            Some(Role::Server)
        );
        // Case-insensitive, like setup input.
        assert_eq!(
            tg.classify_role(&msg(9001, true, "PTUN ROLE Server"), own_id),
            Some(Role::Server)
        );
    }

    #[test]
    fn classify_role_ignores_own_echo() {
        let tg = tg_for_test(9001);
        let m = msg(1001, true, "PTUN ROLE client");
        assert_eq!(tg.classify_role(&m, 1001), None);
    }

    #[test]
    fn classify_role_ignores_unexpected_sender_and_non_bot() {
        let tg = tg_for_test(9001);
        assert_eq!(
            tg.classify_role(&msg(7777, true, "PTUN ROLE client"), 1001),
            None
        );
        assert_eq!(
            tg.classify_role(&msg(9001, false, "PTUN ROLE client"), 1001),
            None
        );
    }

    #[test]
    fn classify_role_rejects_garbage() {
        let tg = tg_for_test(9001);
        let own_id = 1001;
        assert_eq!(
            tg.classify_role(&msg(9001, true, "PTUN ROLE banana"), own_id),
            None
        );
        assert_eq!(
            tg.classify_role(&msg(9001, true, "PTUN ROLE"), own_id),
            None
        );
        assert_eq!(
            tg.classify_role(&msg(9001, true, "PTUN ROLE  "), own_id),
            None
        );
        assert_eq!(
            tg.classify_role(&msg(9001, true, "PTUN v1 1.2.3.4:5"), own_id),
            None
        );
        assert_eq!(
            tg.classify_role(&msg(9001, true, "PTUN READY my-secret"), own_id),
            None
        );
        assert_eq!(tg.classify_role(&msg(9001, true, "hello"), own_id), None);
    }

    #[test]
    fn classify_role_accepts_fresh_and_dateless_line() {
        let tg = tg_for_test(9001);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        assert_eq!(
            tg.classify_role(&msg_at(9001, true, "PTUN ROLE client", now - 5), 1001),
            Some(Role::Client)
        );
        // date 0 (synthetic) is accepted rather than deadlocking the exchange.
        assert_eq!(
            tg.classify_role(&msg_at(9001, true, "PTUN ROLE client", 0), 1001),
            Some(Role::Client)
        );
    }

    #[test]
    fn classify_role_rejects_stale_line() {
        let tg = tg_for_test(9001);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let m = msg_at(9001, true, "PTUN ROLE client", now - 3600);
        assert_eq!(tg.classify_role(&m, 1001), None);
    }

    #[test]
    fn bye_and_renegotiate_are_well_formed() {
        assert_eq!(format!("{BYE_PREFIX}secret"), "PTUN BYE secret");
        assert_eq!(
            format!("{RENEGOTIATE_PREFIX}secret"),
            "PTUN RENEGOTIATE secret"
        );
    }

    #[test]
    fn classify_signal_accepts_fresh_bye_and_renegotiate() {
        let tg = tg_for_test(9001);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let m = msg_at(9001, true, "PTUN BYE shared-secret", now - 5);
        assert_eq!(
            tg.classify_signal(&m, 1001, "shared-secret"),
            Some(SignalKind::Bye)
        );
        let m = msg_at(9001, true, "PTUN RENEGOTIATE shared-secret", now - 5);
        assert_eq!(
            tg.classify_signal(&m, 1001, "shared-secret"),
            Some(SignalKind::Renegotiate)
        );
    }

    #[test]
    fn classify_signal_accepts_fresh_ready_as_peer_up() {
        let tg = tg_for_test(9001);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let m = msg_at(9001, true, "PTUN READY shared-secret", now - 5);
        assert_eq!(
            tg.classify_signal(&m, 1001, "shared-secret"),
            Some(SignalKind::PeerUp)
        );
        // Dateless (synthetic) line is accepted, like the other classifications.
        let m = msg(9001, true, "PTUN READY shared-secret");
        assert_eq!(
            tg.classify_signal(&m, 1001, "shared-secret"),
            Some(SignalKind::PeerUp)
        );
    }

    #[test]
    fn classify_signal_ignores_own_echo_unexpected_sender_and_non_bot() {
        let tg = tg_for_test(9001);
        assert_eq!(
            tg.classify_signal(
                &msg(1001, true, "PTUN BYE shared-secret"),
                1001,
                "shared-secret"
            ),
            None
        );
        assert_eq!(
            tg.classify_signal(
                &msg(7777, true, "PTUN BYE shared-secret"),
                1001,
                "shared-secret"
            ),
            None
        );
        assert_eq!(
            tg.classify_signal(
                &msg(9001, false, "PTUN BYE shared-secret"),
                1001,
                "shared-secret"
            ),
            None
        );
    }

    #[test]
    fn classify_signal_rejects_mismatched_or_missing_secret() {
        let tg = tg_for_test(9001);
        assert_eq!(
            tg.classify_signal(
                &msg(9001, true, "PTUN BYE wrong-secret"),
                1001,
                "shared-secret"
            ),
            None
        );
        assert_eq!(
            tg.classify_signal(
                &msg(9001, true, "PTUN RENEGOTIATE wrong-secret"),
                1001,
                "shared-secret"
            ),
            None
        );
        assert_eq!(
            tg.classify_signal(
                &msg(9001, true, "PTUN READY wrong-secret"),
                1001,
                "shared-secret"
            ),
            None
        );
        assert_eq!(
            tg.classify_signal(&msg(9001, true, "PTUN BYE"), 1001, "shared-secret"),
            None
        );
    }

    #[test]
    fn classify_signal_rejects_stale_and_garbage_lines() {
        let tg = tg_for_test(9001);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let stale = msg_at(9001, true, "PTUN BYE shared-secret", now - 3600);
        assert_eq!(tg.classify_signal(&stale, 1001, "shared-secret"), None);
        assert_eq!(
            tg.classify_signal(
                &msg(9001, true, "PTUN BYE trailing junk ok"),
                1001,
                "shared-secret"
            ),
            None // body is not exactly the secret
        );
        assert_eq!(
            tg.classify_signal(&msg(9001, true, "PTUN v1 1.2.3.4:5"), 1001, "shared-secret"),
            None
        );
    }
}
