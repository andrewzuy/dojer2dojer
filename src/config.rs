use crate::role::Role;
use anyhow::Context;
use serde::Deserialize;
use std::path::Path;

/// Tool configuration, loaded from TOML.
#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    /// STUN servers to try, in order, e.g. `"stun.l.google.com:19302"`.
    pub stun_servers: Vec<String>,
    /// Interval between outbound punch packets, in milliseconds.
    #[serde(default = "default_punch_interval_ms")]
    pub punch_interval_ms: u64,
    /// How long to keep trying to hole-punch before giving up, in seconds.
    #[serde(default = "default_punch_timeout_secs")]
    pub punch_timeout_secs: u64,
    /// How often (in seconds) to send a QUIC keep-alive PING while the tunnel
    /// is idle, so NAT port mappings don't expire and drop the connection.
    /// `0` disables keep-alive.
    #[serde(default = "default_keep_alive_interval_secs")]
    pub keep_alive_interval_secs: u64,
    /// Local TCP port to listen on (the "client side" of the tunnel).
    pub local_tcp_listen_port: Option<u16>,
    /// Where to forward incoming tunneled TCP (the "server side" of the tunnel).
    pub remote_target_addr: Option<String>,
    /// This machine's role: `"client"` or `"server"` (v2). Optional: when
    /// absent, the role is selected interactively at startup (the CLI
    /// `--role` flag wins over this key).
    #[serde(default)]
    pub role: Option<String>,
    /// Optional BitTorrent Mainline DHT address exchange (the `[dht]`
    /// table). The default exchange when the table carries a `secret`.
    #[serde(default)]
    pub dht: Option<DhtConfig>,
}

/// BitTorrent Mainline DHT address-exchange settings (see `src/dht.rs`).
///
/// Both operators paste the *same* `secret` into their configs; from it (and
/// their role) each side derives its announcement key pair, PUTs its public
/// address under its own key, and reads the peer's under the peer's key —
/// no accounts, no bots, no copy/paste.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct DhtConfig {
    /// The shared secret both operators must paste into their configs. It
    /// seeds the ed25519 key derivation for the announcement records, so
    /// only someone holding the secret can write a record — and only the
    /// two operators who share it look for each other's.
    pub secret: String,
    /// How long (seconds) to wait for the peer's address before failing the
    /// attempt (the supervisor retries; the manual prompt is never entered
    /// automatically).
    #[serde(default = "default_dht_timeout_secs")]
    pub timeout_secs: u64,
    /// How often (in seconds) to re-PUT our address while the process lives —
    /// the presence beat that keeps the DHT record inside the peer's
    /// staleness gate. `0` disables the heartbeat.
    #[serde(default = "default_dht_announce_interval_secs")]
    pub announce_interval_secs: u64,
    /// Bootstrap nodes (`ip:port`), e.g. `["router.bittorrent.com:6881"]`.
    /// Empty = the crate's default public Mainline routers.
    #[serde(default)]
    pub bootstrap_nodes: Vec<String>,
}

impl DhtConfig {
    /// True when the table is usable for the DHT exchange: the shared secret
    /// is present. DHT is the default exchange only for complete tables
    /// (see `cli::resolve_exchange_mode`).
    pub fn is_complete(&self) -> bool {
        !self.secret.trim().is_empty()
    }
}

fn default_dht_timeout_secs() -> u64 {
    120
}

fn default_dht_announce_interval_secs() -> u64 {
    60
}

fn default_punch_interval_ms() -> u64 {
    500
}

fn default_punch_timeout_secs() -> u64 {
    30
}

fn default_keep_alive_interval_secs() -> u64 {
    5
}

impl Config {
    /// Load and parse the config file at `path`.
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("reading config file {}", path.display()))?;
        let cfg: Config = toml::from_str(&text)
            .with_context(|| format!("parsing config file {}", path.display()))?;
        if cfg.stun_servers.is_empty() {
            anyhow::bail!("config: `stun_servers` must contain at least one server");
        }
        if let Some(r) = &cfg.role {
            Role::parse(r).ok_or_else(|| {
                anyhow::anyhow!("config: `role` must be \"client\" or \"server\" (got {r:?})")
            })?;
        }
        Ok(cfg)
    }

    /// The role declared in the config, if any (validated at load time).
    pub fn declared_role(&self) -> Option<Role> {
        self.role.as_deref().and_then(Role::parse)
    }

    /// Role-aware validation (v2): once the role is known, the role-specific
    /// key must be present (and valid). Called after role selection — from
    /// the CLI flag, the config, or the interactive setup prompt.
    pub fn validate_for_role(&self, role: Role) -> anyhow::Result<()> {
        match role {
            Role::Client => {
                self.local_tcp_listen_port.ok_or_else(|| {
                    anyhow::anyhow!(
                        "config: `local_tcp_listen_port` is required for the client role \n                     \
                         (the local TCP port to expose through the tunnel)"
                    )
                })?;
            }
            Role::Server => {
                let target = self.remote_target_addr.as_deref().ok_or_else(|| {
                    anyhow::anyhow!(
                        "config: `remote_target_addr` is required for the server role \n                     \
                         (the private ip:port to forward tunneled TCP to)"
                    )
                })?;
                target.parse::<std::net::SocketAddr>().with_context(|| {
                    format!("config: `remote_target_addr` = {target:?} is not a valid ip:port")
                })?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A minimal in-memory config builder for the pure validation tests.
    fn cfg(role: Option<&str>, port: Option<u16>, target: Option<&str>) -> Config {
        Config {
            stun_servers: vec!["stun.l.google.com:19302".into()],
            punch_interval_ms: 500,
            punch_timeout_secs: 30,
            keep_alive_interval_secs: 5,
            local_tcp_listen_port: port,
            remote_target_addr: target.map(str::to_string),
            role: role.map(str::to_string),
            dht: None,
        }
    }

    #[test]
    fn validate_for_role_client() {
        cfg(None, Some(12345), None)
            .validate_for_role(Role::Client)
            .unwrap();
        let err = cfg(None, None, None)
            .validate_for_role(Role::Client)
            .unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("local_tcp_listen_port"), "{msg}");
        assert!(msg.contains("client role"), "{msg}");
    }

    #[test]
    fn validate_for_role_server() {
        cfg(None, None, Some("192.168.1.50:22"))
            .validate_for_role(Role::Server)
            .unwrap();
        let err = cfg(None, None, None)
            .validate_for_role(Role::Server)
            .unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("remote_target_addr"), "{msg}");
        assert!(msg.contains("server role"), "{msg}");
        let err = cfg(None, None, Some("not-an-addr"))
            .validate_for_role(Role::Server)
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("not a valid ip:port"),
            "{err:#}"
        );
    }

    #[test]
    fn declared_role_parses_and_rejects() {
        assert_eq!(
            cfg(Some("client"), None, None).declared_role(),
            Some(Role::Client)
        );
        assert_eq!(
            cfg(Some("Server"), None, None).declared_role(),
            Some(Role::Server)
        );
        assert_eq!(
            cfg(Some("  server "), None, None).declared_role(),
            Some(Role::Server)
        );
        assert_eq!(cfg(None, None, None).declared_role(), None);
        // Garbage is rejected at load time.
        let dir = std::env::temp_dir();
        let path = dir.join("p2p-tunnel-test-badrole.toml");
        std::fs::write(&path, "stun_servers = [\"a:1\"]\nrole = \"banana\"\n").unwrap();
        let err = Config::load(&path).unwrap_err();
        assert!(format!("{err:#}").contains("must be \"client\" or \"server\""));
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn dht_is_complete_matrix() {
        let base = DhtConfig {
            secret: "s".into(),
            timeout_secs: 120,
            announce_interval_secs: 60,
            bootstrap_nodes: vec![],
        };
        assert!(base.is_complete());
        assert!(
            !DhtConfig {
                secret: "  ".into(),
                ..base
            }
            .is_complete()
        );
    }

    #[test]
    fn loads_full_config() {
        let dir = std::env::temp_dir();
        let path = dir.join("p2p-tunnel-test-config.toml");
        std::fs::write(
            &path,
            r#"
stun_servers = ["stun.l.google.com:19302"]
local_tcp_listen_port = 12345
remote_target_addr = "127.0.0.1:8080"
"#,
        )
        .unwrap();
        let cfg = Config::load(&path).unwrap();
        assert_eq!(cfg.stun_servers, vec!["stun.l.google.com:19302"]);
        assert_eq!(cfg.punch_interval_ms, 500); // default
        assert_eq!(cfg.punch_timeout_secs, 30); // default
        assert_eq!(cfg.keep_alive_interval_secs, 5); // default
        assert_eq!(cfg.local_tcp_listen_port, Some(12345));
        assert_eq!(cfg.remote_target_addr.as_deref(), Some("127.0.0.1:8080"));
        assert_eq!(cfg.dht, None); // absent table → None
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn loads_dht_section() {
        let dir = std::env::temp_dir();
        let path = dir.join("p2p-tunnel-test-config-dht.toml");
        std::fs::write(
            &path,
            r#"
stun_servers = ["stun.l.google.com:19302"]

[dht]
secret = "my-secret"
bootstrap_nodes = ["127.0.0.1:6881"]
"#,
        )
        .unwrap();
        let cfg = Config::load(&path).unwrap();
        let dht = cfg.dht.expect("[dht] table present");
        assert_eq!(dht.secret, "my-secret");
        assert_eq!(dht.timeout_secs, 120); // default
        assert_eq!(dht.announce_interval_secs, 60); // default
        assert_eq!(dht.bootstrap_nodes, vec!["127.0.0.1:6881"]);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn dht_timeout_and_interval_overrides() {
        let dir = std::env::temp_dir();
        let path = dir.join("p2p-tunnel-test-config-dht2.toml");
        std::fs::write(
            &path,
            r#"
stun_servers = ["stun.l.google.com:19302"]

[dht]
secret = "s"
timeout_secs = 5
announce_interval_secs = 0
"#,
        )
        .unwrap();
        let cfg = Config::load(&path).unwrap();
        let dht = cfg.dht.unwrap();
        assert_eq!(dht.timeout_secs, 5);
        assert_eq!(dht.announce_interval_secs, 0); // explicit 0 disables the beat
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn explicit_overrides_win() {
        let dir = std::env::temp_dir();
        let path = dir.join("p2p-tunnel-test-config2.toml");
        std::fs::write(
            &path,
            r#"
stun_servers = ["a:1", "b:2"]
punch_interval_ms = 250
punch_timeout_secs = 5
keep_alive_interval_secs = 0
"#,
        )
        .unwrap();
        let cfg = Config::load(&path).unwrap();
        assert_eq!(cfg.punch_interval_ms, 250);
        assert_eq!(cfg.punch_timeout_secs, 5);
        assert_eq!(cfg.keep_alive_interval_secs, 0); // explicit override
        assert_eq!(cfg.local_tcp_listen_port, None);
        assert_eq!(cfg.remote_target_addr, None);
        let _ = std::fs::remove_file(&path);
    }
}
