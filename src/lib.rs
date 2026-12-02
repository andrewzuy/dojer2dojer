//! Library crate: the p2p-tunnel pipeline modules, exposed for integration
//! tests (see `tests/`). The binary in `src/main.rs` is a thin driver over
//! these.

pub mod cli;
pub mod config;
pub mod debug_log;
pub mod punch;
pub mod quic;
pub mod role;
pub mod setup;
pub mod stun;
pub mod supervisor;
pub mod telegram;
pub mod telegram_actor;
pub mod tui;
pub mod tui_state;
pub mod tunnel;
