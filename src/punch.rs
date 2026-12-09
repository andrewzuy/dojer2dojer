//! UDP hole punching.
//!
//! We send a small UDP packet (with a random session nonce) to the peer's
//! public address every `punch_interval_ms`, while concurrently waiting on the
//! same socket for a packet FROM the peer. The first packet from the peer
//! means our NAT binding is (or will be) open: "hole punched".
//!
//! Both sides run the exact same code simultaneously; when both NATs have seen
//! outbound traffic to each other, the inbound packets flow through.
//!
//! **Completion tail.** Punch completion is asymmetric: the first side to
//! *receive* a packet would otherwise stop punching immediately — and a peer
//! whose loop only starts (or only re-targets) a moment later would never
//! see a packet and time out, while the finished side sits in the QUIC
//! handshake forever. So after the first inbound packet the punch keeps
//! sending for a short tail (a few intervals) before returning, giving the
//! peer's loop a packet to complete on. The extra packets are harmless to a
//! peer already past punching (QUIC drops them as unknown datagrams).

use anyhow::Context;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::UdpSocket;
use tracing::{debug, info};

use crate::config::Config;

/// Punch a hole toward `peer_addr`, resolving when a packet from the peer
/// arrives (or erroring on timeout).
///
/// Uses the same `socket` we'll later run QUIC on — the outbound punch
/// packets establish the NAT binding that lets QUIC's Initial packets in.
pub async fn punch(socket: &UdpSocket, peer_addr: SocketAddr, cfg: &Config) -> anyhow::Result<()> {
    let nonce: [u8; 8] = rand::random();
    let interval = Duration::from_millis(cfg.punch_interval_ms.max(10));
    let timeout = Duration::from_secs(cfg.punch_timeout_secs);

    info!(
        %peer_addr,
        interval_ms = interval.as_millis(),
        timeout_secs = timeout.as_secs(),
        nonce_hex = %hex(&nonce),
        "starting hole punching"
    );

    let start = tokio::time::Instant::now();

    // Send the first punch packet immediately, before racing it against the
    // inbound-packet branch. `select!` picks a ready branch randomly, so the
    // first inbound packet racing the first tick could otherwise win and
    // return "hole punched" without ever sending — a party that punches
    // first would then be unanswered and time out.
    socket
        .send_to(&nonce, peer_addr)
        .await
        .context("sending punch packet")?;
    let mut sent = 1u64;

    let mut tick = tokio::time::interval(interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut buf = [0u8; 1024];

    // Consume the first (immediately-ready) tick — the first punch packet
    // was already sent above.
    tick.tick().await;

    // How long to keep punching after the first inbound packet, so the
    // peer's (possibly just-started or just-retargeted) loop completes on
    // one of our packets — see the module docs.
    let tail = (interval * 2).max(Duration::from_millis(500));
    let mut done_at: Option<tokio::time::Instant> = None;

    loop {
        tokio::select! {
            _ = tick.tick() => {
                // Subsequent ticks → punch again at the interval.
                socket
                    .send_to(&nonce, peer_addr)
                    .await
                    .context("sending punch packet")?;
                sent += 1;
                debug!(peer = %peer_addr, sent, "sent punch packet");
                // The completion tail elapsed — we're done.
                if let Some(d) = done_at
                    && tokio::time::Instant::now() >= d
                {
                    return Ok(());
                }
            }
            res = socket.recv_from(&mut buf) => {
                // On Windows, ICMP "port/host unreachable" replies to our
                // outbound punch packets surface as *recv errors* (Linux
                // drops them silently). Expected while the peer's NAT is
                // still closed — log and keep punching until timeout.
                let (n, from) = match res {
                    Ok(ok) => ok,
                    Err(e) => {
                        debug!(error = %e, "recv error during punch (likely ICMP unreachable); continuing");
                        continue;
                    }
                };
                if from == peer_addr {
                    if done_at.is_none() {
                        info!(
                            from = %from,
                            bytes = n,
                            sent,
                            elapsed_ms = start.elapsed().as_millis(),
                            "hole punched: packet received from peer"
                        );
                        // Keep punching for the tail so the peer's loop can
                        // complete on our packets too — do NOT return yet.
                        done_at = Some(tokio::time::Instant::now() + tail);
                    }
                    continue;
                }
                debug!(from = %from, "ignoring packet from non-peer address while punching");
            }
            _ = tokio::time::sleep_until(start + timeout) => {
                // The overall timeout won — if the tail had already
                // completed, report success rather than a timeout.
                if done_at.is_some() {
                    return Ok(());
                }
                anyhow::bail!(
                    "hole punching timed out after {}s: no packet from {peer_addr} \
                     (sent {sent} punch packets)",
                    timeout.as_secs()
                );
            }
        }
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_cfg(interval_ms: u64, timeout_secs: u64) -> Config {
        Config {
            stun_servers: vec!["stun.l.google.com:19302".into()],
            punch_interval_ms: interval_ms,
            punch_timeout_secs: timeout_secs,
            keep_alive_interval_secs: 5,
            local_tcp_listen_port: None,
            remote_target_addr: None,
            role: None,
            telegram: None,
        }
    }

    #[tokio::test]
    async fn punch_succeeds_when_peer_sends() {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let peer_addr: SocketAddr = peer.local_addr().unwrap();
        let my_addr = socket.local_addr().unwrap();

        // Fake peer: waits a bit (so our punch packets are "in flight"), then
        // sends us a packet — as a real peer would once its NAT lets us in.
        let peer_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            peer.send_to(b"hello from peer", my_addr).await.unwrap();
        });

        punch(&socket, peer_addr, &test_cfg(50, 5))
            .await
            .expect("punch should succeed once peer replies");
        peer_task.await.unwrap();
    }

    #[tokio::test]
    async fn punch_keeps_sending_after_completion_so_the_peer_completes() {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let peer_addr: SocketAddr = peer.local_addr().unwrap();
        let my_addr = socket.local_addr().unwrap();

        // The peer sends us one packet (we complete on it), then keeps
        // listening: our completion tail must deliver *more* packets so a
        // peer loop that starts late (or just re-targeted) also completes.
        let peer_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(80)).await;
            peer.send_to(b"punch one", my_addr).await.unwrap();
            let mut tail_packets = 0u32;
            let mut buf = [0u8; 64];
            let deadline = tokio::time::Instant::now() + Duration::from_millis(900);
            loop {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                match tokio::time::timeout(remaining, peer.recv_from(&mut buf)).await {
                    Ok(Ok((_n, _from))) => tail_packets += 1,
                    _ => break,
                }
            }
            tail_packets
        });

        punch(&socket, peer_addr, &test_cfg(50, 5))
            .await
            .expect("punch should succeed");
        let tail_packets = peer_task.await.unwrap();
        assert!(
            tail_packets >= 2,
            "the completion tail must keep punching after the first inbound packet (got {tail_packets})"
        );
    }

    #[tokio::test]
    async fn punch_ignores_other_senders() {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let stranger = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let peer_addr: SocketAddr = peer.local_addr().unwrap();
        let my_addr = socket.local_addr().unwrap();

        let stranger_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            stranger.send_to(b"not you", my_addr).await.unwrap();
        });
        let peer_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            peer.send_to(b"the real one", my_addr).await.unwrap();
        });

        // Should ignore the stranger's packet and succeed on the peer's.
        punch(&socket, peer_addr, &test_cfg(50, 5))
            .await
            .expect("punch should succeed on the real peer's packet");
        stranger_task.await.unwrap();
        peer_task.await.unwrap();
    }

    #[tokio::test]
    async fn punch_times_out_without_peer() {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        // 127.0.0.1:9 (discard) never answers.
        let peer_addr: SocketAddr = "127.0.0.1:9".parse().unwrap();
        let res = punch(&socket, peer_addr, &test_cfg(50, 1)).await;
        let err = res.expect_err("punch should time out");
        assert!(err.to_string().contains("timed out"), "got: {err}");
    }
}
