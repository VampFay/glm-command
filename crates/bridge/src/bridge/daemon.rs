//! Daemon mode — a simple long-running process.
//!
//! Phase 3 daemon does NOT manage remote commands or device registration.
//! It prints bridge identity, API target, and waits for Ctrl+C.
//! Full daemon functionality (device registration, heartbeat, remote
//! control) lands in later phases.

use anyhow::Result;
use tracing::info;

pub struct DaemonArgs {
    pub api_url: url::Url,
    pub bridge_id: String,
}

pub async fn run_daemon(args: DaemonArgs) -> Result<()> {
    println!("╔══════════════════════════════════════════════╗");
    println!("║         GLM Command Bridge — Daemon          ║");
    println!("╠══════════════════════════════════════════════╣");
    println!("║  Bridge ID : {:<31}║", truncate(&args.bridge_id, 31));
    println!(
        "║  API URL   : {:<31}║",
        truncate(args.api_url.as_str(), 31)
    );
    println!("║  Version   : {:<31}║", env!("CARGO_PKG_VERSION"));
    println!("║  Status    : idle (no sessions)             ║");
    println!("╚══════════════════════════════════════════════╝");
    println!();
    println!("This daemon is a placeholder. Full device registration,");
    println!("heartbeat, and remote control land in a later phase.");
    println!();
    println!("Press Ctrl+C to stop.");
    println!();

    info!(target: "glm-bridge", bridge_id = %args.bridge_id, api = %args.api_url, "daemon started");

    tokio::signal::ctrl_c().await?;
    info!(target: "glm-bridge", "received Ctrl+C, shutting down");
    println!("\nShutting down.");
    Ok(())
}

fn truncate(s: &str, max: usize) -> String {
    if max == 0 {
        return String::new();
    }
    if s.chars().count() <= max {
        s.to_string()
    } else {
        let end = s
            .char_indices()
            .nth(max - 1)
            .map(|(i, _)| i)
            .unwrap_or(s.len());
        format!("{}…", &s[..end])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncate_handles_ascii_and_bounds() {
        assert_eq!(truncate("hello", 5), "hello");
        assert_eq!(truncate("hello", 10), "hello");
        assert_eq!(truncate("hello world", 5), "hell…");
        assert_eq!(truncate("hello", 1), "…");
        assert_eq!(truncate("hello", 0), "");
    }

    #[test]
    fn truncate_handles_multibyte_utf8() {
        assert_eq!(truncate("你好世界", 4), "你好世界");
        assert_eq!(truncate("你好世界！", 4), "你好世…");
        assert_eq!(truncate("🎉🚀✨🔥🌟", 3), "🎉🚀…");
        assert_eq!(truncate("a🎉b🚀c", 3), "a🎉…");
    }
}
