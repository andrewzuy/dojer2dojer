//! Bounded, timestamped ring buffer of Telegram-path events, plus the
//! `tracing` collector layer that feeds it.
//!
//! The TUI render loop paints the latest entries of this buffer inside a
//! dedicated "telegram debug" window next to the main body. The window is
//! the source of truth for *what is happening on the Telegram channel*:
//! every sendMessage/getUpdates round trip, every classification of an
//! incoming message, the handshake and the supervisor's high-level steps.
//!
//! Two producers write to the buffer:
//!
//!   - the [`CollectorLayer`], a `tracing` layer that forwards every event
//!     from the `p2p_tunnel_lib::telegram` module. This is what makes the
//!     window a complete per-call HTTP and protocol timeline — call sites
//!     in `telegram.rs` keep emitting their usual `debug!`/`info!`/`warn!`
//!     and they land here automatically.
//!   - direct [`push`] calls from the render loop (mode toggles) and from
//!     the `TuiHandle` event mirror, which copies every `TuiEvent::Log` into
//!     the buffer, so the supervisor's high-level steps (client init,
//!     handshake status, address announcement, fallback) land here too.
//!
//! Everything is scrubbed before it is stored: the bot API token and the
//! shared `[telegram].secret` never appear in the window, even if a future
//! code path logs the raw protocol line. Lines older than [`MAX_LINES`]
//! are dropped (the newest [`MAX_LINES`] lines survive).

use std::collections::VecDeque;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, Layer};

/// Maximum number of timestamped lines kept in the buffer (oldest dropped).
pub const MAX_LINES: usize = 200;

/// Upper bound on a single stored line's length (characters). Long lines are
/// truncated on a char boundary.
pub const MAX_LINE_CHARS: usize = 400;

/// One captured debug line: its age relative to the buffer's reference point
/// (captured at startup), its level tag and its (scrubbed) text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DebugLine {
    /// How long after the reference point this line was captured.
    pub elapsed: Duration,
    /// `D` (debug), `I` (info), `W` (warn) or `E` (error).
    pub level: &'static str,
    /// The scrubbed message text.
    pub message: String,
}

/// Format an [`Duration`] as `MM:SS.T` (e.g. `00:04.2`). Pure and testable.
pub fn format_elapsed(d: Duration) -> String {
    let total = d.as_secs();
    let mins = total / 60;
    let secs = total % 60;
    let tenths = d.subsec_millis() / 100;
    format!("{mins:02}:{secs:02}.{tenths}")
}

/// Truncate on a char boundary with an ellipsis; never panics.
pub fn truncate(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_string();
    }
    let mut out: String = s.chars().take(max_chars.saturating_sub(1)).collect();
    out.push('…');
    out
}

/// Scrub `value` so no credential survives it: the shared readiness secret and
/// any `bot<digits>:<token>` span (the bot API token, also embedded in URLs we
/// never want in a window) become placeholder markers. The scrub is applied
/// exactly once, at buffer-push time, so no producer is allowed to forget.
fn scrub_with(value: &str, secret: Option<&str>) -> String {
    let mut out = value.to_string();
    if let Some(secret) = secret
        && !secret.is_empty()
    {
        out = out.replace(secret, "[redacted-secret]");
    }
    scrub_token(&out)
}

/// Replace any `bot<digits>:<token>` span in `value` with
/// `[redacted-token]`. `<digits>` is at least one digit; the token is up to
/// 8+ `[A-Za-z0-9_-]` characters. Written by hand (no regex dependency) and
/// UTF-8 safe: we copy one char at a time outside the token spans.
fn scrub_token(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = String::with_capacity(value.len());
    let mut i = 0;
    while i < bytes.len() {
        // `bot` followed by a digit: the shape of the bot API token.
        if bytes[i..].starts_with(b"bot")
            && bytes[i + 3..].first().is_some_and(|b| b.is_ascii_digit())
        {
            let mut j = i + 3;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
            if bytes.get(j) == Some(&b':') {
                let key_start = j + 1;
                let mut k = key_start;
                while k < bytes.len()
                    && (bytes[k].is_ascii_alphanumeric() || bytes[k] == b'_' || bytes[k] == b'-')
                {
                    k += 1;
                }
                if k - key_start >= 8 {
                    out.push_str("[redacted-token]");
                    i = k;
                    continue;
                }
            }
        }
        // Not a token span: copy one UTF-8 char.
        let len = value[i..].chars().next().unwrap().len_utf8();
        out.push_str(&value[i..i + len]);
        i += len;
    }
    out
}

/// Bounded ring buffer of [`DebugLine`]s.
pub struct DebugLog {
    start: Instant,
    lines: VecDeque<DebugLine>,
}

impl DebugLog {
    /// Empty buffer with `start` captured now. Use [`with_start`](Self::with_start)
    /// to take a reference point from outside.
    pub fn new() -> Self {
        Self::with_start(Instant::now())
    }

    pub fn with_start(start: Instant) -> Self {
        Self {
            start,
            lines: VecDeque::new(),
        }
    }

    /// Scrub, cap, insert and trim one line. `at` is the capture time.
    pub fn push(&mut self, at: Instant, level: &'static str, message: String) {
        let message = truncate(
            &scrub_with(&message, current_secret().as_deref()),
            MAX_LINE_CHARS,
        );
        if message.trim().is_empty() {
            return;
        }
        let elapsed = at.saturating_duration_since(self.start);
        self.lines.push_back(DebugLine {
            elapsed,
            level,
            message,
        });
        while self.lines.len() > MAX_LINES {
            self.lines.pop_front();
        }
    }

    pub fn clear(&mut self) {
        self.lines.clear();
    }

    pub fn len(&self) -> usize {
        self.lines.len()
    }

    pub fn is_empty(&self) -> bool {
        self.lines.is_empty()
    }

    pub fn lines(&self) -> impl Iterator<Item = &DebugLine> {
        self.lines.iter()
    }
}

impl Default for DebugLog {
    fn default() -> Self {
        Self::new()
    }
}

fn current_secret() -> Option<String> {
    let slot = SECRET.get_or_init(|| Mutex::new(None));
    slot.lock().unwrap_or_else(|p| p.into_inner()).clone()
}

/// The shared `[telegram].secret`, set once at startup. Never logged.
static SECRET: OnceLock<Mutex<Option<String>>> = OnceLock::new();

/// Set the secret that `push` will redact. An empty or whitespace secret
/// disables scrubbing of the secret (nothing is ever printed anyway).
pub fn set_secret(secret: &str) {
    let secret = secret.trim().to_string();
    let mut slot = SECRET
        .get_or_init(|| Mutex::new(None))
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    *slot = if secret.is_empty() {
        None
    } else {
        Some(secret)
    };
}

/// The process-wide buffer.
static BUFFER: OnceLock<Mutex<DebugLog>> = OnceLock::new();

fn buffer() -> &'static Mutex<DebugLog> {
    BUFFER.get_or_init(|| Mutex::new(DebugLog::new()))
}

/// (Re)initialize the shared buffer from the current time, so elapsed times
/// in the window start at zero. Called once at startup.
pub fn init() {
    let mut buf = buffer().lock().unwrap_or_else(|p| p.into_inner());
    *buf = DebugLog::new();
}

/// Insert one line (level tag: `"D"`/`"I"`/`"W"`/`"E"`).
pub fn push(level: &'static str, message: String) {
    let mut buf = buffer().lock().unwrap_or_else(|p| p.into_inner());
    buf.push(Instant::now(), level, message);
}

/// Drop all buffered lines.
pub fn clear() {
    buffer().lock().unwrap_or_else(|p| p.into_inner()).clear();
}

/// Number of buffered lines.
pub fn len() -> usize {
    buffer().lock().unwrap_or_else(|p| p.into_inner()).len()
}

/// Snapshot of the buffered lines (cloned, newest last).
pub fn snapshot() -> Vec<DebugLine> {
    buffer()
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .lines()
        .cloned()
        .collect()
}

/// Map a `tracing` level to our single-char tag.
fn tag_for(level: &tracing::Level) -> &'static str {
    use tracing::Level;
    match *level {
        Level::TRACE => "D",
        Level::DEBUG => "D",
        Level::INFO => "I",
        Level::WARN => "W",
        Level::ERROR => "E",
    }
}

/// A `tracing` layer that forwards every event from the telegram module into
/// the shared buffer. Non-telegram events are ignored (the TUI is the single
/// source of truth — nothing else is emitted to the console).
pub struct CollectorLayer;

/// `Value::record_debug` sink: flattens the message field and any structured
/// fields into one readable line.
struct MessageVisitor {
    message: String,
}

impl Visit for MessageVisitor {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        // `{:?}` on a `format_args!("{}", ...)` renders the formatted string
        // verbatim, so `error = %e` yields the Display text, not the raw
        // Debug of the error.
        let text = format!("{value:?}");
        if field.name() == "message" {
            self.message = text;
        } else {
            append_field(&mut self.message, field.name(), text);
        }
    }

    /// Bare `&str` fields (e.g. `method`) bypass `record_debug` via
    /// `record_str`; keep them verbatim too instead of picking up the
    /// quoting `Debug` rendering of `&str`.
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message = value.to_string();
        } else {
            append_field(&mut self.message, field.name(), value.to_string());
        }
    }
}

fn append_field(message: &mut String, name: &str, value: String) {
    if message.is_empty() {
        message.push_str(&value);
    } else {
        message.push(' ');
        message.push_str(&format!("{name}={value}"));
    }
}

impl<S: tracing::Subscriber> Layer<S> for CollectorLayer {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        let meta = event.metadata();
        if !meta.target().starts_with("p2p_tunnel_lib::telegram") {
            return;
        }
        let tag = tag_for(meta.level());
        let mut visitor = MessageVisitor {
            message: String::new(),
        };
        event.record(&mut visitor);
        push(tag, visitor.message);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    use tracing_subscriber::layer::SubscriberExt;

    /// Serialize the tests that touch the process-wide buffer / secret slot —
    /// cargo runs tests in parallel, and those slots are shared.
    fn serial() -> std::sync::MutexGuard<'static, ()> {
        static TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        TEST_LOCK.lock().unwrap()
    }

    #[test]
    fn format_elapsed_renders_mm_ss_tenths() {
        assert_eq!(format_elapsed(Duration::from_secs(0)), "00:00.0");
        assert_eq!(format_elapsed(Duration::from_millis(150)), "00:00.1");
        assert_eq!(format_elapsed(Duration::from_secs(64)), "01:04.0");
        assert_eq!(format_elapsed(Duration::from_millis(4_820)), "00:04.8");
    }

    #[test]
    fn truncate_is_char_boundary_safe() {
        let s = "héllo wörld";
        assert_eq!(truncate(s, 100), s);
        let t = truncate("aaaaaaaaaa", 4);
        assert_eq!(t, "aaa…");
        // Multibyte strings must never panic.
        let t = truncate("ππππππππππ", 3);
        assert!(t.ends_with('…'));
    }

    #[test]
    fn scrub_with_redacts_secret_and_token() {
        assert_eq!(
            scrub_with("PTUN READY hunter2-hunter2", Some("hunter2-hunter2")),
            "PTUN READY [redacted-secret]"
        );
        // The bot API token also shows up in URLs — scrub it too.
        assert_eq!(
            scrub_with(
                "getMe: https://api.telegram.org/bot123456789:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
                None
            ),
            "getMe: https://api.telegram.org/[redacted-token]"
        );
        // Short strings that merely contain "bot" (e.g. "bolt") are untouched.
        assert_eq!(scrub_with("boltsn", None), "boltsn");
    }

    #[test]
    fn push_trims_buffer_to_max_lines() {
        let mut log = DebugLog::with_start(Instant::now());
        for i in 0..(MAX_LINES + 10) {
            log.push(Instant::now(), "I", format!("line {i}"));
        }
        assert_eq!(log.len(), MAX_LINES);
        // Newest survives.
        let snapshot: Vec<_> = log.lines().map(|l| l.message.clone()).collect();
        assert_eq!(snapshot.last().unwrap(), &format!("line {}", MAX_LINES + 9));
        assert!(!snapshot.contains(&"line 0".to_string()));
    }

    #[test]
    fn push_scrubs_and_caps() {
        // Process-wide secret is intentionally not set in tests; the secret
        // path is covered by `scrub_with_redacts_secret_and_token` above.
        let mut log = DebugLog::with_start(Instant::now());
        log.push(Instant::now(), "W", "  ".into());
        assert!(log.is_empty(), "blank lines must not be stored");

        let long = "x".repeat(MAX_LINE_CHARS + 50);
        log.push(Instant::now(), "I", long);
        let line = log.lines().next().unwrap();
        assert!(line.message.chars().count() <= MAX_LINE_CHARS);
    }

    #[test]
    fn push_redacts_secret_via_global_slot() {
        let _guard = serial();
        // Set a secret through the public API (the same call main.rs makes)
        // and verify it is redacted in the stored line.
        set_secret("s3cr3t-value-0123456789");
        {
            let mut log = DebugLog::with_start(Instant::now());
            log.push(
                Instant::now(),
                "D",
                "body s3cr3t-value-0123456789 payload".into(),
            );
            let line = log.lines().next().unwrap();
            assert!(!line.message.contains("s3cr3t-value-0123456789"));
            assert!(line.message.contains("[redacted-secret]"));
        }
        set_secret(""); // reset — keep the shared slot clean for other tests
    }

    #[test]
    fn collector_forwards_telegram_events_to_the_buffer() {
        let _guard = serial();
        init();
        let subscriber = tracing_subscriber::registry().with(CollectorLayer);
        tracing::subscriber::with_default(subscriber, || {
            tracing::warn!(target: "p2p_tunnel_lib::telegram::test", sender = 42i64, "bad thing happened");
            tracing::warn!(target: "p2p_tunnel_lib::tui", "not telegram — must not appear");
            tracing::info!(target: "p2p_tunnel_lib::telegram::test", "plain message");
        });
        let lines = snapshot();
        assert_eq!(lines.len(), 2);
        assert!(lines[0].message.contains("bad thing happened"));
        assert!(lines[0].message.contains("sender=42"));
        assert_eq!(lines[0].level, "W");
        assert!(lines[1].message.contains("plain message"));
        assert_eq!(lines[1].level, "I");
        clear();
    }

    #[test]
    fn collector_stores_bare_str_fields_verbatim() {
        let _guard = serial();
        init();
        let subscriber = tracing_subscriber::registry().with(CollectorLayer);
        let method = "getMe".to_string();
        tracing::subscriber::with_default(subscriber, || {
            tracing::debug!(
                target: "p2p_tunnel_lib::telegram::test",
                method,
                status = 200u16,
                "telegram API call"
            );
        });
        let lines = snapshot();
        assert_eq!(lines.len(), 1);
        // No quoting around the bare string field.
        assert!(lines[0].message.contains("method=getMe"));
        assert!(!lines[0].message.contains("\"getMe\""));
        assert!(lines[0].message.contains("status=200"));
        clear();
    }

    #[test]
    fn collector_scrubs_sensitive_values() {
        let _guard = serial();
        init();
        set_secret("hunter2-hunter2");
        let subscriber = tracing_subscriber::registry().with(CollectorLayer);
        tracing::subscriber::with_default(subscriber, || {
            tracing::warn!(
                target: "p2p_tunnel_lib::telegram::test",
                "failed to connect: bot123456789:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA secret hunter2-hunter2"
            );
        });
        let lines = snapshot();
        assert_eq!(lines.len(), 1);
        assert!(!lines[0].message.contains("123456789"));
        assert!(!lines[0].message.contains("hunter2-hunter2"));
        assert!(lines[0].message.contains("[redacted-token]"));
        assert!(lines[0].message.contains("[redacted-secret]"));
        set_secret("");
        clear();
    }

    #[test]
    fn push_formats_elapsed_relative_to_start() {
        let start = Instant::now() - Duration::from_secs(3);
        let mut log = DebugLog::with_start(start);
        log.push(Instant::now(), "I", "hi".into());
        let line = log.lines().next().unwrap();
        assert!(line.elapsed >= Duration::from_secs(3));
    }

    #[test]
    fn clear_empties_the_buffer() {
        let mut log = DebugLog::with_start(Instant::now());
        log.push(Instant::now(), "I", "a".into());
        log.push(Instant::now(), "I", "b".into());
        assert_eq!(log.len(), 2);
        log.clear();
        assert!(log.is_empty());
    }
}
