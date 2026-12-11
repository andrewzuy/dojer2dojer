//! BitTorrent Mainline DHT address exchange.
//!
//! Both operators paste the same shared `secret` into their `[dht]` config
//! table. From it (plus this machine's role) a BEP 44 *mutable item* key pair
//! is derived deterministically:
//!
//! ```text
//! signing key = ed25519( SHA-256("p2p-tunnel dht v1 " <secret> " " <role>) )
//! ```
//!
//! so each side knows the peer's *public* key without any extra configuration
//! (the peer's key is the derivation under the opposite role). Each side
//! PUTs its announcement — `<unix-ts> <ip:port> <role>` — under its own key,
//! and GETs the peer's under the peer's key. Only the holder of a role's
//! secret can write under that role's key, and the DHT storage nodes enforce
//! the mutable item's sequence number, so a stale record can never masquerade
//! as a newer one.
//!
//! The exchange itself is pull-only (the DHT has no push channel): the
//! supervisor polls the peer's record every [`PHASE_RETRY_SECS`] until
//! `timeout_secs`, re-PUTting its own record on the same cadence so a lost
//! write converges. A background heartbeat re-PUTs the record every
//! `announce_interval_secs` for the life of the process, keeping the timestamp
//! fresh so the peer's staleness gate ([`MAX_ANNOUNCE_AGE`]) never rejects a
//! live peer's record.
//!
//! The Mainline DHT node itself runs in *client* mode (outbound UDP only —
//! both PUT and GET work behind NAT because responses return through the
//! same mapping the query opened). It lives for the whole app: one node is
//! created lazily on the first DHT attempt and shared across attempts.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, bail};
use mainline::{Dht, MutableItem, SigningKey, async_dht::AsyncDht};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::config::DhtConfig;
use crate::role::Role;

/// Domain-separation prefix for the key derivation — a key derived here can
/// never collide with a key derived for any other use of the same secret.
const KEY_DOMAIN: &str = "p2p-tunnel dht v1";

/// A record older than this (by the *publisher's* clock) is treated as stale:
/// the publisher heartbeats every `announce_interval_secs`, so anything older
/// than this is a record of a peer that stopped publishing — i.e. gone. Ten
/// minutes comfortably covers clock skew between the two machines plus a few
/// missed beats.
pub const MAX_ANNOUNCE_AGE: Duration = Duration::from_secs(600);

/// How long one attempt waits for the DHT node to finish bootstrapping
/// before failing the attempt (the supervisor retries).
const BOOTSTRAP_TIMEOUT: Duration = Duration::from_secs(20);

/// Derive this role's signing key from the shared secret. Both sides compute
/// both keys from the same secret, so no key material is exchanged — and only
/// whoever knows the secret can write under either key.
pub fn signing_key(secret: &str, role: Role) -> SigningKey {
    let mut hasher = Sha256::new();
    hasher.update(KEY_DOMAIN.as_bytes());
    hasher.update(b" ");
    hasher.update(secret.trim().as_bytes());
    hasher.update(b" ");
    hasher.update(role.as_str().as_bytes());
    let digest: [u8; 32] = hasher
        .finalize()
        .as_slice()
        .try_into()
        .expect("SHA-256 digests are 32 bytes");
    SigningKey::from_bytes(&digest)
}

/// The public key a role's records live under — what the peer looks up.
pub fn public_key(secret: &str, role: Role) -> [u8; 32] {
    signing_key(secret, role).verifying_key().to_bytes()
}

/// A parsed announcement record: the publisher's claimed address, the role it
/// declared, and when it published (the publisher's clock).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Announcement {
    pub published_at: i64,
    pub addr: SocketAddr,
    pub role: Role,
}

/// Encode an announcement into the DHT value: `"<unix-ts> <ip:port> <role>"`.
pub fn encode_announcement(addr: SocketAddr, role: Role, published_at: i64) -> Vec<u8> {
    format!("{published_at} {addr} {}", role.as_str()).into_bytes()
}

/// Decode and gate a DHT value. Returns `None` for a malformed record, a
/// record declaring our own role (a same-role peer is a misconfiguration the
/// caller surfaces), or one older than [`MAX_ANNOUNCE_AGE`].
///
/// `now` is injected for testability.
pub fn decode_announcement(
    value: &[u8],
    our_role: Role,
    now: i64,
) -> Result<Option<Announcement>, String> {
    let text = std::str::from_utf8(value).map_err(|_| "not valid utf-8".to_string())?;
    let (ts, rest) = text
        .split_once(' ')
        .ok_or_else(|| "missing timestamp".to_string())?;
    let (addr_text, role_text) = rest
        .split_once(' ')
        .ok_or_else(|| "missing address or role".to_string())?;
    let published_at: i64 = ts
        .parse()
        .map_err(|e| format!("bad timestamp {ts:?}: {e}"))?;
    let addr: SocketAddr = addr_text
        .parse()
        .map_err(|e| format!("bad address {addr_text:?}: {e}"))?;
    let role = Role::parse(role_text.trim()).ok_or_else(|| "unknown role".to_string())?;
    // A peer of our own role cannot be the tunnel counterpart — surface it as
    // a clear misconfiguration instead of punching at a same-role peer.
    if role == our_role {
        return Err(format!(
            "the DHT record for the peer declares role {:?} — same as ours \
             (both sides must run opposite roles: one --role client, the other --role server)",
            role
        ));
    }
    // Future timestamps are accepted (the publisher's clock may run ahead);
    // only records that are clearly old are rejected as stale.
    if now - published_at > MAX_ANNOUNCE_AGE.as_secs() as i64 {
        return Ok(None);
    }
    Ok(Some(Announcement {
        published_at,
        addr,
        role,
    }))
}

fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Wall-clock milliseconds — the source of the record's sequence numbers.
fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// The DHT node + our derived keys + the presence heartbeat, shared across
/// all supervisor attempts of one run.
pub struct DhtRegistry {
    dht: mainline::async_dht::AsyncDht,
    signing_key: SigningKey,
    peer_public: [u8; 32],
    /// Serializes our own writes to the DHT record (the supervisor's attempt
    /// loop and the presence heartbeat both re-PUT it). Only THIS process
    /// writes under our key — the key is derived from secret + role — so the
    /// lock makes the sequence number strictly monotonic across writers.
    write_lock: std::sync::Arc<Mutex<()>>,
    /// The last sequence number written, so [`now_ms`] can never go
    /// backwards for a reader (e.g. an NTP step) and wedge the record.
    last_seq: std::sync::Arc<AtomicI64>,
    heartbeat: Option<Heartbeat>,
}

/// The background presence heartbeat: re-PUTs the address every `interval`
/// so the DHT record's timestamp stays inside the peer's staleness gate for
/// the life of the process. Re-armed (with the fresh address) on every new
/// attempt; stopped by dropping the [`DhtRegistry`].
struct Heartbeat {
    stop: Arc<AtomicBool>,
    join: JoinHandle<()>,
}

impl Drop for Heartbeat {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        self.join.abort();
    }
}

impl DhtRegistry {
    /// Create the DHT node (client mode), derive the keys from the secret +
    /// role, and wait for the routing table to fill. A bootstrap failure is a
    /// retryable error — the caller drops the (absent) registry and the next
    /// attempt retries.
    pub async fn start(cfg: &DhtConfig, role: Role) -> anyhow::Result<Self> {
        debug!("starting the DHT node (client mode)…");
        let mut builder = Dht::builder();
        // The crate default (2 s) is tuned for fast internet peers; real
        // Mainline routers are often slower to answer, and a query that
        // "completes" with zero responders wastes a bootstrap round.
        builder.request_timeout(Duration::from_secs(5));
        if !cfg.bootstrap_nodes.is_empty() {
            // EXTRA to the crate's default routers, not a replacement: a
            // single throttled or down router must not starve the bootstrap.
            let nodes = resolve_bootstrap_nodes(&cfg.bootstrap_nodes).await?;
            builder.extra_bootstrap(&nodes);
        }
        let dht = tokio::task::spawn_blocking(move || builder.build())
            .await
            .context("the DHT node task panicked")?
            .context("binding the DHT node")?;
        let dht = dht.as_async();
        debug!("DHT node bound — waiting for the routing table to fill…");

        // The routing table must have nodes before any PUT/GET can be routed.
        let bootstrapped = tokio::time::timeout(BOOTSTRAP_TIMEOUT, dht.bootstrapped())
            .await
            .context("the DHT bootstrap query timed out")?;
        if !bootstrapped {
            bail!(
                "could not bootstrap to the BitTorrent DHT — check outbound UDP \
                 and the `bootstrap_nodes` list (the public routers may be down \
                 or unreachable from this network)"
            );
        }
        info!("DHT node bootstrapped — exchanging addresses over the Mainline DHT");

        let signing_key = signing_key(&cfg.secret, role);
        let peer_public = public_key(&cfg.secret, role.opposite());
        Ok(Self {
            dht,
            signing_key,
            peer_public,
            write_lock: std::sync::Arc::new(Mutex::new(())),
            last_seq: std::sync::Arc::new(AtomicI64::new(0)),
            heartbeat: None,
        })
    }

    /// Build a registry around an already-running node. Used by the local
    /// testnet integration test (`tests/dht_exchange.rs`) — production code
    /// always goes through [`DhtRegistry::start`].
    pub fn from_dht(dht: mainline::async_dht::AsyncDht, cfg: &DhtConfig, role: Role) -> Self {
        let signing_key = signing_key(&cfg.secret, role);
        let peer_public = public_key(&cfg.secret, role.opposite());
        Self {
            dht,
            signing_key,
            peer_public,
            write_lock: std::sync::Arc::new(Mutex::new(())),
            last_seq: std::sync::Arc::new(AtomicI64::new(0)),
            heartbeat: None,
        }
    }

    /// PUT our announcement under our own key (time-based sequence number,
    /// serialized against the heartbeat via [`Self::write_lock`]). A failure
    /// is retryable — the caller re-PUTs on its next slice.
    pub async fn publish(&self, addr: SocketAddr, role: Role) -> anyhow::Result<()> {
        put_announcement(
            &self.dht,
            &self.signing_key,
            &self.last_seq,
            &self.write_lock,
            &encode_announcement(addr, role, now_unix()),
        )
        .await?;
        debug!(%addr, "announced our address on the DHT");
        Ok(())
    }

    /// GET the peer's record. `Ok(None)` = nothing stored yet (or stale);
    /// `Err` = a malformed record or a same-role misconfiguration.
    pub async fn lookup_peer(&self, our_role: Role) -> anyhow::Result<Option<Announcement>> {
        let item = self
            .dht
            .get_mutable_most_recent(&self.peer_public, None)
            .await;
        let Some(item) = item else {
            return Ok(None);
        };
        match decode_announcement(item.value(), our_role, now_unix()) {
            Ok(Some(a)) => {
                info!(addr = %a.addr, seq = item.seq(), "peer address found on the DHT");
                Ok(Some(a))
            }
            Ok(None) => {
                debug!("the peer's DHT record is stale — waiting for a fresh one");
                Ok(None)
            }
            Err(e) => {
                warn!(error = %e, "the peer's DHT record failed validation");
                Err(anyhow::anyhow!(e))
            }
        }
    }

    /// Arm (or re-target) the presence heartbeat: re-PUT [`addr`] every
    /// `interval` until the registry is dropped. `interval == 0` disables it.
    pub fn arm_heartbeat(&mut self, addr: SocketAddr, role: Role, interval: Duration) {
        // Drop any previous heartbeat first — its address is replaced.
        self.heartbeat = None;
        if interval.is_zero() {
            return;
        }
        let stop = Arc::new(AtomicBool::new(false));
        let task_stop = Arc::clone(&stop);
        let dht = self.dht.clone();
        let signing_key = self.signing_key.clone();
        let last_seq = std::sync::Arc::clone(&self.last_seq);
        let write_lock = std::sync::Arc::clone(&self.write_lock);
        let join = tokio::spawn(async move {
            loop {
                tokio::time::sleep(interval).await;
                if task_stop.load(Ordering::Relaxed) {
                    break;
                }
                let value = encode_announcement(addr, role, now_unix());
                match put_announcement(&dht, &signing_key, &last_seq, &write_lock, &value).await {
                    Ok(_) => debug!(%addr, "heartbeat re-announced our address on the DHT"),
                    Err(e) => debug!(
                        error = %format!("{e:#}"),
                        "heartbeat PUT failed — retrying next beat"
                    ),
                }
            }
        });
        self.heartbeat = Some(Heartbeat { stop, join });
    }
}

/// PUT one announcement under a role's key.
///
/// The sequence number is wall-clock milliseconds, kept strictly increasing
/// per process (under `write_lock`, immune to an NTP step). Per BEP 44 a
/// storage node accepts a write whenever `incoming seq > stored seq`, so a
/// huge time-based seq is accepted EVERYWHERE — including by stale replicas
/// left by earlier runs with diverged seqs.
///
/// The old read-modify-write-with-CAS loop could not recover from that
/// divergence: its re-read saw the majority replica's seq while a straggler
/// node kept rejecting the PUT, so publishes failed forever with
/// "CAS check failed". Only THIS process writes under a given key (derived
/// from secret + role), so there is no lost-update risk to guard against.
/// A failure here is retryable — the caller re-PUTs on its next slice.
async fn put_announcement(
    dht: &AsyncDht,
    key: &SigningKey,
    last_seq: &AtomicI64,
    write_lock: &Mutex<()>,
    value: &[u8],
) -> anyhow::Result<()> {
    let _guard = write_lock.lock().await;
    let seq = now_ms().max(last_seq.load(Ordering::Relaxed) + 1);
    last_seq.store(seq, Ordering::Relaxed);
    let item = MutableItem::new(key.clone(), value, seq, None);
    dht.put_mutable(item, None)
        .await
        .map(|_| ())
        .context("PUT announcement to the DHT")
}

/// Resolve the configured bootstrap list into socket addresses. Literals are
/// parsed without DNS; hostnames go through the resolver.
async fn resolve_bootstrap_nodes(nodes: &[String]) -> anyhow::Result<Vec<SocketAddr>> {
    let mut out = Vec::with_capacity(nodes.len());
    for n in nodes {
        let n = n.trim();
        if n.is_empty() {
            continue;
        }
        match n.parse::<SocketAddr>() {
            Ok(addr) => out.push(addr),
            Err(_) => {
                let resolved = tokio::net::lookup_host(n)
                    .await
                    .with_context(|| format!("resolving bootstrap node {n:?}"))?
                    .collect::<Vec<_>>();
                out.extend(resolved);
            }
        }
    }
    anyhow::ensure!(
        !out.is_empty(),
        "the `bootstrap_nodes` list resolved to nothing"
    );
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addr(s: &str) -> SocketAddr {
        s.parse().unwrap()
    }

    #[test]
    fn key_derivation_is_deterministic_and_role_separated() {
        let a = signing_key("my-secret", Role::Client);
        let b = signing_key("my-secret", Role::Client);
        assert_eq!(a.verifying_key().to_bytes(), b.verifying_key().to_bytes());
        // Different role → different key (the two sides never collide).
        let c = signing_key("my-secret", Role::Server);
        assert_ne!(a.verifying_key().to_bytes(), c.verifying_key().to_bytes());
        // Different secret → different key.
        let d = signing_key("other", Role::Client);
        assert_ne!(a.verifying_key().to_bytes(), d.verifying_key().to_bytes());
        // Whitespace is normalized (config paste hygiene).
        assert_eq!(
            signing_key("  my-secret ", Role::Client)
                .verifying_key()
                .to_bytes(),
            a.verifying_key().to_bytes()
        );
    }

    #[test]
    fn announcement_round_trips() {
        let value = encode_announcement(addr("1.2.3.4:5678"), Role::Server, 1_700_000_000);
        let a = decode_announcement(&value, Role::Client, 1_700_000_000)
            .unwrap()
            .expect("fresh record accepted");
        assert_eq!(a.addr, addr("1.2.3.4:5678"));
        assert_eq!(a.role, Role::Server);
        assert_eq!(a.published_at, 1_700_000_000);
    }

    #[test]
    fn stale_records_are_rejected_not_errored() {
        let value = encode_announcement(addr("1.2.3.4:5678"), Role::Server, 1_000_000);
        let now = 1_000_000 + MAX_ANNOUNCE_AGE.as_secs() as i64 + 1;
        assert!(
            decode_announcement(&value, Role::Client, now)
                .unwrap()
                .is_none()
        );
        // Exactly at the boundary it is still accepted.
        let now = 1_000_000 + MAX_ANNOUNCE_AGE.as_secs() as i64;
        assert!(
            decode_announcement(&value, Role::Client, now)
                .unwrap()
                .is_some()
        );
        // A future timestamp (publisher's clock ahead) is accepted.
        assert!(
            decode_announcement(&value, Role::Client, 500_000)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn same_role_record_is_a_clear_error() {
        let value = encode_announcement(addr("1.2.3.4:5678"), Role::Client, 1_700_000_000);
        let err = decode_announcement(&value, Role::Client, 1_700_000_000).unwrap_err();
        assert!(err.contains("same as ours"), "{err}");
        assert!(err.contains("--role"), "{err}");
    }

    #[test]
    fn malformed_records_are_errors() {
        let now = 1_700_000_000;
        for bad in [
            "",
            "nope",
            "123",
            "123 1.2.3.4",
            "123 1.2.3.4:1 bogus",
            "xx 1.2.3.4:1 server",
        ] {
            assert!(
                decode_announcement(bad.as_bytes(), Role::Client, now).is_err(),
                "{bad:?} should be rejected"
            );
        }
    }

    #[tokio::test]
    async fn bootstrap_list_resolves() {
        let nodes = resolve_bootstrap_nodes(&["127.0.0.1:6881".into(), " localhost:6882 ".into()])
            .await
            .unwrap();
        assert!(nodes.contains(&addr("127.0.0.1:6881")));
        assert!(nodes.iter().any(|n| n.port() == 6882));
        // An empty (or blank) list is an error, not a silent default.
        assert!(resolve_bootstrap_nodes(&[] as &[String]).await.is_err());
        assert!(resolve_bootstrap_nodes(&["  ".to_string()]).await.is_err());
    }
}
