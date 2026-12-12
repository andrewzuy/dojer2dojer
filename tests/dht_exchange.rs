//! End-to-end DHT exchange test: two `DhtRegistry` instances (one per role)
//! running against a *local* mainline `Testnet` — no public routers, no real
//! network.
//!
//! Covers the exchange the supervisor relies on:
//! - the server side PUTs its announcement, the client side GETs it back
//!   (and vice versa) through the local DHT;
//! - a record written under one role's key is only ever found by the
//!   opposite-role lookup (the key derivation separates the two sides);
//! - a peer that never published yields `Ok(None)` (the supervisor keeps
//!   polling), not an error.

use std::net::{Ipv4Addr, SocketAddr};
use std::time::{Duration, Instant};

use mainline::{Dht, Testnet};
use p2p_tunnel_lib::config::DhtConfig;
use p2p_tunnel_lib::dht::DhtRegistry;
use p2p_tunnel_lib::role::Role;

/// The two tests each spin up a local testnet plus several DHT actor
/// threads. Cargo runs tests in a binary in parallel by default, and on a
/// small CI runner that oversubscribes the CPU enough for loopback replies
/// to blow past the request timeout — serialize them.
static TESTNET_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn test_cfg(bootstrap: Vec<String>) -> DhtConfig {
    DhtConfig {
        secret: "integration-secret".into(),
        timeout_secs: 30,
        announce_interval_secs: 0, // the test drives the PUTs itself
        bootstrap_nodes: bootstrap,
    }
}

/// Build a client-mode DHT node bootstrapped to the local testnet, and wrap
/// it in a registry for `role`.
async fn registry_for(bootstrap: &[String], role: Role, cfg: &DhtConfig) -> DhtRegistry {
    let mut builder = Dht::builder();
    // Bind to loopback explicitly (the default is 0.0.0.0). On Windows a
    // wildcard-bound socket's source-address selection for loopback
    // destinations is unreliable, and the testnet nodes reply from
    // 127.0.0.1 — with a wildcard bind the replies can be dropped before
    // the node ever sees them. This is how mainline's own tests build
    // client nodes for a local testnet.
    builder.bind_address(Ipv4Addr::LOCALHOST);
    if !bootstrap.is_empty() {
        builder.bootstrap(
            &bootstrap
                .iter()
                .map(|s| s.parse::<SocketAddr>().expect("testnet bootstrap address"))
                .collect::<Vec<_>>(),
        );
    }
    let dht = tokio::task::spawn_blocking(move || builder.build())
        .await
        .expect("the DHT node task panicked")
        .expect("binding the DHT node");
    let dht = dht.as_async();
    // `bootstrapped()` is a find_node-for-ourself round, and a single round
    // can come back empty on a loaded CI runner (the request timeout expires
    // before the testnet node's loopback reply lands). Give the node repeated
    // rounds until it has the testnet in its table — the same way the real
    // app's supervisor keeps retrying against the public routers.
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut bootstrapped = false;
    while Instant::now() < deadline {
        bootstrapped = tokio::time::timeout(Duration::from_secs(10), dht.bootstrapped())
            .await
            .expect("a bootstrapped() round hung");
        if bootstrapped {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(
        bootstrapped,
        "the node never bootstrapped to the local testnet"
    );
    DhtRegistry::from_dht(dht, cfg, role)
}

/// Poll `f` until it yields `Some(x)` or the deadline passes.
async fn poll_until<T, F, Fut>(f: F, timeout: Duration) -> Option<T>
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(v) = f().await {
            return Some(v);
        }
        if Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_sides_exchange_addresses_over_a_local_dht() {
    let _guard = TESTNET_LOCK.lock().await;
    // A 5-node seeded testnet on 127.0.0.1 — the local stand-in for the
    // public Mainline routers (extra nodes = extra responders per round).
    let testnet = tokio::task::spawn_blocking(|| Testnet::builder(5).build().expect("testnet"))
        .await
        .expect("the testnet task panicked");
    let cfg = test_cfg(testnet.bootstrap.clone());

    let client = registry_for(&testnet.bootstrap, Role::Client, &cfg).await;
    let server = registry_for(&testnet.bootstrap, Role::Server, &cfg).await;

    // The server publishes; the client must find it.
    let server_addr: SocketAddr = "10.0.0.2:2222".parse().unwrap();
    server
        .publish(server_addr, Role::Server)
        .await
        .expect("server publish");
    let found = poll_until(
        || async {
            client
                .lookup_peer(Role::Client)
                .await
                .expect("client lookup")
                .filter(|a| a.addr == server_addr)
        },
        Duration::from_secs(30),
    )
    .await
    .expect("the client never found the server's record on the local DHT");
    assert_eq!(found.role, Role::Server);

    // Symmetric: the client publishes, the server finds it.
    let client_addr: SocketAddr = "10.0.0.1:1234".parse().unwrap();
    client
        .publish(client_addr, Role::Client)
        .await
        .expect("client publish");
    let found = poll_until(
        || async {
            server
                .lookup_peer(Role::Server)
                .await
                .expect("server lookup")
                .filter(|a| a.addr == client_addr)
        },
        Duration::from_secs(30),
    )
    .await
    .expect("the server never found the client's record on the local DHT");
    assert_eq!(found.role, Role::Client);

    // A re-PUT with a newer address supersedes the old record (the CAS
    // sequence bump the publish path does) — the lookup sees the new one.
    let server_addr2: SocketAddr = "10.0.0.2:3333".parse().unwrap();
    server
        .publish(server_addr2, Role::Server)
        .await
        .expect("server re-publish");
    let found = poll_until(
        || async {
            client
                .lookup_peer(Role::Client)
                .await
                .expect("client lookup")
                .filter(|a| a.addr == server_addr2)
        },
        Duration::from_secs(30),
    )
    .await
    .expect("the client never saw the server's updated record");
    assert_ne!(found.addr, server_addr);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_silent_peer_is_none_not_an_error() {
    let _guard = TESTNET_LOCK.lock().await;
    let testnet = tokio::task::spawn_blocking(|| Testnet::builder(5).build().expect("testnet"))
        .await
        .expect("the testnet task panicked");
    let cfg = test_cfg(testnet.bootstrap.clone());
    let client = registry_for(&testnet.bootstrap, Role::Client, &cfg).await;

    // Nobody published under the server's key — the lookup must come back
    // `Ok(None)` (the supervisor keeps polling), never an error.
    for _ in 0..5 {
        let found = client.lookup_peer(Role::Client).await.expect("lookup");
        assert!(found.is_none(), "unexpected record: {found:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
