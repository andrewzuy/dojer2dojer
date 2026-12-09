//! Integration smoke test for the Telegram bot-to-bot signaling layer.
//!
//! Spawns `tests/telegram/mock_bot_api.py` (a tiny mock of the Bot API),
//! points the client at it via `PTUN_TELEGRAM_API_BASE`, and verifies the
//! full exchange: `getMe` → `sendMessage(our addr)` → `getUpdates` poll →
//! peer address parsed, with our own echoed send ignored.
//!
//! Skipped automatically when `python3` is unavailable.

use std::net::SocketAddr;
use std::time::Duration;

use p2p_tunnel_lib::config::TelegramConfig;
use p2p_tunnel_lib::telegram_actor::{TelegramActor, TelegramEvent, WaitError};

/// The env var PTUN_TELEGRAM_API_BASE is process-global, so every test in
/// this file serializes on the lock before spawning its mock and setting it —
/// otherwise parallel tests clobber each other's port.
static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn telegram_exchange_against_mock_bot_api() {
    // Find python3; skip if absent (CI runners all have it, but be polite).
    let _guard = ENV_LOCK.lock().await;
    let python = match which_python() {
        Some(p) => p,
        None => {
            eprintln!("skip: python3 not found");
            return;
        }
    };

    // Pick a free port.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().unwrap().port();
    drop(listener);

    let mut mock = std::process::Command::new(&python)
        .arg("tests/telegram/mock_bot_api.py")
        .arg(port.to_string())
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn mock bot api");
    let mut mock_out = mock.stdout.take().expect("mock stdout");
    let mock_out_handle = std::thread::spawn(move || {
        let mut buf = String::new();
        use std::io::Read;
        let _ = mock_out.read_to_string(&mut buf);
        buf
    });

    // Give the server a moment to bind.
    wait_for_port(port).await;

    // The env var is process-global; this is the only test that sets it.
    // SAFETY: single-threaded set before any concurrent reader; the lib's
    // `api_base()` only reads it at call time.
    unsafe { std::env::set_var("PTUN_TELEGRAM_API_BASE", format!("http://127.0.0.1:{port}")) };

    let cfg = TelegramConfig {
        token: "test:token".into(),
        peer_bot_id: 9001,
        timeout_secs: 15,
        secret: Some("test-secret".into()),
        announce_interval_secs: 0, // heartbeat off — this test is one-shot
    };
    let mut actor = TelegramActor::start(&cfg).await.expect("start watcher");

    // The exchange (send our addr → poll) is `send_announce` +
    // `await_event`. The mock keeps a stale PTUN line in the queue; the
    // watcher must *drain* that backlog at startup instead of consuming it,
    // accepting only the peer's *fresh* v2 address, which the mock posts
    // once it sees our send. The mock then also delivers a *delayed* line
    // from the peer's previous run (older epoch, older Telegram date) — the
    // registry gate must reject it, so no second, different address may
    // ever surface.
    let own: SocketAddr = "198.51.100.9:4433".parse().unwrap();
    let result = tokio::time::timeout(Duration::from_secs(10), async {
        actor.send_announce(own).await?;
        let mut got = None;
        // Loop until the peer's fresh address arrives (skipping the echo
        // and any stale line the watcher surfaces).
        while got.is_none() {
            match actor
                .await_event(
                    Some(std::time::Instant::now() + Duration::from_secs(5)),
                    || false,
                )
                .await
            {
                Ok(TelegramEvent::PeerAddress(addr)) => got = Some(addr),
                Ok(_) => continue,
                Err(WaitError::Timeout) => {
                    return Err(anyhow::anyhow!("timed out waiting for the peer address"));
                }
                Err(e) => return Err(anyhow::anyhow!("await_event failed: {e:?}")),
            }
        }
        let got = got.unwrap();
        // Watch a bit longer: the mock delivers a delayed announcement from
        // the peer's *previous* run right after the fresh one. The registry
        // gate must drop it — the address may never change again.
        let quiet_until = std::time::Instant::now() + Duration::from_millis(1500);
        loop {
            let remaining = quiet_until.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            match actor.await_event(Some(quiet_until), || false).await {
                Ok(TelegramEvent::PeerAddress(addr)) => {
                    anyhow::ensure!(
                        addr == got,
                        "stale announcement leaked through the gate: {got} → {addr}"
                    );
                }
                Ok(_) => {}
                Err(WaitError::Timeout) => break, // quiet window passed — good
                Err(e) => return Err(anyhow::anyhow!("await_event failed: {e:?}")),
            }
        }
        Ok(got)
    })
    .await;

    let _ = mock.kill();
    let _ = mock.wait();
    let mock_log = mock_out_handle.join().unwrap_or_default();

    let got = match result {
        Ok(r) => r.unwrap_or_else(|e| {
            eprintln!("--- mock log ---\n{mock_log}\n--- end mock log ---");
            panic!("address exchange failed: {e:#}")
        }),
        Err(_) => {
            eprintln!("--- mock log ---\n{mock_log}\n--- end mock log ---");
            panic!("address exchange hung")
        }
    };
    assert_eq!(got, "203.0.113.7:48000".parse::<SocketAddr>().unwrap());
    drop(actor);
}

/// Spawn the mock bot API in signal mode and verify that a fresh signal line
/// interrupts `wait_signal` with the right signal: BYE and RENEGOTIATE lines
/// are returned directly, a fresh READY line is returned as PeerUp.
/// The peer's foreground lines (READY / ROLE / address) are buffered, not
/// swallowed — they are for the foreground polls to consume.
async fn wait_signal_against_mock(signal: &str) -> Result<TelegramEvent, String> {
    let _guard = ENV_LOCK.lock().await;
    let python = match which_python() {
        Some(p) => p,
        None => return Err("skip: python3 not found".into()),
    };
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().unwrap().port();
    drop(listener);

    let mut mock = std::process::Command::new(&python)
        .arg("tests/telegram/mock_bot_api.py")
        .arg(port.to_string())
        .env("MOCK_SIGNAL", signal)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn mock bot api");

    let mut mock_out = mock.stdout.take().expect("mock stdout");
    let mock_out_handle = std::thread::spawn(move || {
        let mut buf = String::new();
        use std::io::Read;
        let _ = mock_out.read_to_string(&mut buf);
        buf
    });

    wait_for_port(port).await;

    // SAFETY: same as the exchange test — single-threaded set before any
    // concurrent reader; the lib's `api_base()` only reads it at call time.
    unsafe { std::env::set_var("PTUN_TELEGRAM_API_BASE", format!("http://127.0.0.1:{port}")) };

    let cfg = TelegramConfig {
        token: "test:token".into(),
        peer_bot_id: 9001,
        timeout_secs: 10,
        secret: Some("test-secret".into()),
        announce_interval_secs: 0,
    };
    let mut actor = TelegramActor::start(&cfg).await.expect("start watcher");
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        actor.await_event(
            Some(std::time::Instant::now() + Duration::from_secs(8)),
            || false,
        ),
    )
    .await;

    let _ = mock.kill();
    let _ = mock.wait();
    let mock_log = mock_out_handle.join().unwrap_or_default();

    match result {
        Ok(Ok(event)) => Ok(event),
        Ok(Err(e)) => {
            eprintln!("--- mock log ---\n{mock_log}\n--- end mock log ---");
            Err(format!("await_event failed: {e:?}"))
        }
        Err(_) => {
            eprintln!("--- mock log ---\n{mock_log}\n--- end mock log ---");
            Err("await_event hung".into())
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wait_signal_returns_peer_bye_against_mock_bot_api() {
    match wait_signal_against_mock("BYE").await {
        Ok(sig) => assert!(matches!(sig, TelegramEvent::PeerBye), "got {sig:?}"),
        Err(e) if e.starts_with("skip:") => {
            eprintln!("{e}");
        }
        Err(e) => panic!("{e}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wait_signal_returns_peer_renegotiate_against_mock_bot_api() {
    match wait_signal_against_mock("RENEGOTIATE").await {
        Ok(sig) => assert!(matches!(sig, TelegramEvent::PeerRenegotiate), "got {sig:?}"),
        Err(e) if e.starts_with("skip:") => {
            eprintln!("{e}");
        }
        Err(e) => panic!("{e}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wait_signal_returns_peer_up_against_mock_bot_api() {
    match wait_signal_against_mock("READY").await {
        Ok(sig) => assert!(matches!(sig, TelegramEvent::PeerReady), "got {sig:?}"),
        Err(e) if e.starts_with("skip:") => {
            eprintln!("{e}");
        }
        Err(e) => panic!("{e}"),
    }
}

fn which_python() -> Option<String> {
    std::process::Command::new("python3")
        .arg("--version")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .ok()
        .filter(|s| s.success())
        .map(|_| "python3".to_string())
}

async fn wait_for_port(port: u16) {
    for _ in 0..50 {
        if tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_ok()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("mock bot api did not start on port {port}");
}
