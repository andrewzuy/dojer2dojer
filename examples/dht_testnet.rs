//! Local BitTorrent Mainline DHT testnet — a drill/test helper that spins up
//! a small seeded DHT network on 127.0.0.1 and keeps it alive, so two
//! `p2p-tunnel` processes can exchange addresses over a *local* DHT instead
//! of the public routers.
//!
//! Usage: `cargo run --example dht_testnet -- [node_count]`
//! Prints one `BOOTSTRAP <ip:port>` line per node on stdout, then idles
//! forever (Ctrl-C to stop).

use mainline::Testnet;

fn main() {
    let count: usize = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(3);

    let testnet = Testnet::builder(count)
        .build()
        .expect("failed to build the local DHT testnet");

    // stdout is line-buffered when piped — flush so the drill sees the lines.
    use std::io::Write;
    let stdout = std::io::stdout();
    let mut out = stdout.lock();
    for b in &testnet.bootstrap {
        writeln!(out, "BOOTSTRAP {b}").expect("write bootstrap line");
    }
    out.flush().expect("flush bootstrap lines");

    // Keep the testnet alive until killed.
    loop {
        std::thread::sleep(std::time::Duration::from_secs(3600));
    }
}
