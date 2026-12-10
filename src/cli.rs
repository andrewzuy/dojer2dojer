use clap::Parser;
use std::net::SocketAddr;
use std::path::PathBuf;

use crate::config::Config;
use crate::tui;
use crate::tui_state::ExchangeMode;

/// P2P NAT-traversal tunnel over QUIC.
#[derive(Debug, Parser)]
#[command(name = "p2p-tunnel", version, about)]
pub struct Cli {
    /// Path to the TOML config file.
    #[arg(long, default_value = "./config.toml")]
    pub config: PathBuf,
    /// Enable debug logging (RUST_LOG takes precedence if set).
    #[arg(long)]
    pub verbose: bool,
    /// Force the BitTorrent Mainline DHT address exchange (requires a
    /// `[dht]` config table with a `secret`). DHT is the *default* when a
    /// usable table is configured (see `--manual`); this flag only errors
    /// early on a missing table.
    #[arg(long)]
    pub dht: bool,
    /// Force the manual "type the peer address" prompt — CLI mode only (it is
    /// a hard error together with the TUI). DHT is the default exchange when
    /// a usable `[dht]` table is configured; this flag opts out of that
    /// default.
    #[arg(long)]
    pub manual: bool,
    /// This machine's role: `client` (listen on 127.0.0.1 and forward to the
    /// peer's service) or `server` (expose the local service to the peer).
    /// Can also be set as `role` in the config file (the flag wins). When
    /// neither is given, the role is selected interactively at startup.
    #[arg(long, value_name = "ROLE")]
    pub role: Option<String>,
    /// Show the live terminal UI (auto-enabled when attached to a TTY).
    #[arg(long)]
    pub tui: bool,
    /// Force the plain log output, even when attached to a TTY.
    #[arg(long)]
    pub no_tui: bool,
}

/// Why [`prompt_peer_addr`] stopped without producing an address.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PromptBail {
    /// The user aborted the prompt (q / Esc / Ctrl-C).
    Aborted,
    /// stdin was closed (EOF).
    Eof,
}

/// Read the peer's public address from the user, re-prompting until valid.
///
/// `read` is a closure returning the next user-input outcome. Injecting it
/// keeps this function pure and testable; the caller (`main.rs`) supplies
/// either a plain `stdin` read or the TUI's inline prompt editor.
///
/// One-shot interactive prompt: briefly blocking the async runtime on input
/// is acceptable here (the pipeline is otherwise idle waiting for this).
pub fn prompt_peer_addr(
    read: &mut dyn FnMut() -> std::io::Result<tui::PromptOutcome>,
) -> Result<SocketAddr, PromptBail> {
    loop {
        let line = match read().map_err(|_| PromptBail::Aborted)? {
            tui::PromptOutcome::Line(line) => line,
            tui::PromptOutcome::Aborted => return Err(PromptBail::Aborted),
            tui::PromptOutcome::Eof => return Err(PromptBail::Eof),
        };
        let line = line.trim();
        if line.is_empty() {
            eprintln!("Address cannot be empty, please try again.");
            continue;
        }
        match parse_peer_addr(line) {
            Ok(addr) => return Ok(addr),
            Err(e) => eprintln!("Invalid address '{line}': {e}. Please try again."),
        }
    }
}

/// Parse a "host:port" string into a SocketAddr with a helpful error.
pub fn parse_peer_addr(input: &str) -> Result<SocketAddr, String> {
    input
        .trim()
        .parse::<SocketAddr>()
        .map_err(|e| format!("{e:?}"))
}

/// Resolve the effective address-exchange mode (DHT first).
///
/// Precedence:
/// 1. explicit `--manual` forces manual, no matter what;
/// 2. explicit `--dht` requires a usable `[dht]` table (the `secret`) and is
///    a hard error otherwise;
/// 3. no flag: DHT is the *default* when the table is usable, manual
///    otherwise.
///
/// Pure and unit-tested. The mode never changes at runtime: the manual prompt
/// is CLI-only and is entered only through this resolution.
pub fn resolve_exchange_mode(cli: &Cli, cfg: &Config) -> Result<ExchangeMode, String> {
    if cli.manual {
        return Ok(ExchangeMode::Manual);
    }
    let dht = cfg.dht.as_ref();
    if cli.dht {
        return match dht.filter(|d| d.is_complete()) {
            Some(_) => Ok(ExchangeMode::Dht),
            None => Err(
                "--dht: no usable `[dht]` table in the config — it needs a `secret` \
                 (see the sample config comments)"
                    .to_string(),
            ),
        };
    }
    if dht.is_some_and(|d| d.is_complete()) {
        Ok(ExchangeMode::Dht) // default: DHT when configured
    } else {
        Ok(ExchangeMode::Manual)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::DhtConfig;

    fn cli_from(args: &[&str]) -> Cli {
        Cli::parse_from(args)
    }

    fn base_cfg() -> Config {
        Config {
            stun_servers: vec!["stun.l.google.com:19302".into()],
            punch_interval_ms: 500,
            punch_timeout_secs: 30,
            keep_alive_interval_secs: 5,
            local_tcp_listen_port: None,
            remote_target_addr: None,
            role: None,
            dht: None,
        }
    }

    fn complete_table() -> DhtConfig {
        DhtConfig {
            secret: "my-secret".into(),
            timeout_secs: 120,
            announce_interval_secs: 60,
            bootstrap_nodes: vec![],
        }
    }

    // ── resolve_exchange_mode matrix ────────────────────────────────

    #[test]
    fn mode_defaults_to_manual_without_table() {
        let cli = cli_from(&["p2p-tunnel"]);
        let cfg = base_cfg();
        assert_eq!(
            resolve_exchange_mode(&cli, &cfg).unwrap(),
            ExchangeMode::Manual
        );
    }

    #[test]
    fn mode_defaults_to_dht_with_complete_table() {
        let cli = cli_from(&["p2p-tunnel"]);
        let mut cfg = base_cfg();
        cfg.dht = Some(complete_table());
        assert_eq!(
            resolve_exchange_mode(&cli, &cfg).unwrap(),
            ExchangeMode::Dht
        );
    }

    #[test]
    fn mode_defaults_to_manual_with_incomplete_table() {
        let cli = cli_from(&["p2p-tunnel"]);
        let mut cfg = base_cfg();
        cfg.dht = Some(DhtConfig {
            secret: "   ".into(), // blank secret → incomplete
            ..complete_table()
        });
        assert_eq!(
            resolve_exchange_mode(&cli, &cfg).unwrap(),
            ExchangeMode::Manual
        );
    }

    #[test]
    fn explicit_dht_requires_table() {
        let cli = cli_from(&["p2p-tunnel", "--dht"]);
        let cfg = base_cfg();
        let err = resolve_exchange_mode(&cli, &cfg).unwrap_err();
        assert!(err.contains("no usable"), "{err}");
        let mut cfg = base_cfg();
        cfg.dht = Some(DhtConfig {
            secret: "  ".into(),
            ..complete_table()
        });
        assert!(resolve_exchange_mode(&cli, &cfg).is_err());
        cfg.dht = Some(complete_table());
        assert_eq!(
            resolve_exchange_mode(&cli, &cfg).unwrap(),
            ExchangeMode::Dht
        );
    }

    #[test]
    fn manual_flag_wins_over_table_and_dht_flag() {
        let mut cfg = base_cfg();
        cfg.dht = Some(complete_table());
        let cli = cli_from(&["p2p-tunnel", "--manual"]);
        assert_eq!(
            resolve_exchange_mode(&cli, &cfg).unwrap(),
            ExchangeMode::Manual
        );
        // Even alongside --dht (explicit opt-out wins).
        let cli = cli_from(&["p2p-tunnel", "--manual", "--dht"]);
        assert_eq!(
            resolve_exchange_mode(&cli, &cfg).unwrap(),
            ExchangeMode::Manual
        );
    }

    #[test]
    fn parses_valid_addrs() {
        assert_eq!(
            parse_peer_addr("1.2.3.4:1234").unwrap(),
            "1.2.3.4:1234".parse().unwrap()
        );
        assert_eq!(
            parse_peer_addr(" [2001:db8::1]:443 ").unwrap(),
            "[2001:db8::1]:443".parse().unwrap()
        );
    }

    #[test]
    fn rejects_invalid_addrs() {
        assert!(parse_peer_addr("not-an-addr").is_err());
        assert!(parse_peer_addr("1.2.3.4").is_err()); // missing port
        assert!(parse_peer_addr("").is_err());
    }
}
