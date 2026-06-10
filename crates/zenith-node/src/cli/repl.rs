//! Minimal interactive control shell.

use std::io::{self, Write};
use std::sync::Arc;

use crate::context::{NodeContext, ShutdownReason};
use tokio::io::{AsyncBufReadExt, BufReader};

/// REPL komut çıktısı.
#[derive(Debug, PartialEq)]
pub enum ReplAction {
    /// Çıktı metni yazdır, devam et.
    Print(String),
    /// Shutdown isteği gönder, devam et.
    Shutdown,
    /// REPL'den çık.
    Quit,
    /// Boş satır, bir şey yapma.
    Noop,
}

/// Bir satır girdiyi parse ederek ne yapılacağını döner.
/// Saf fonksiyon — I/O yok, test edilebilir.
pub fn parse_command(input: &str) -> ReplAction {
    match input.trim() {
        "" => ReplAction::Noop,
        "help" | "?" => ReplAction::Print(
            "status    — print node health\nshutdown  — request graceful stop\nquit      — exit repl (node keeps running)".into(),
        ),
        "status" => ReplAction::Print("__status__".into()),
        "shutdown" => ReplAction::Shutdown,
        "quit" | "exit" => ReplAction::Quit,
        other => ReplAction::Print(format!("unknown command: {other}")),
    }
}

pub async fn run(ctx: Arc<NodeContext>) -> anyhow::Result<()> {
    let stdin = tokio::io::stdin();
    let mut reader = BufReader::new(stdin).lines();
    let mut stdout = io::stdout();

    writeln!(
        stdout,
        "zenith repl (commands: status, shutdown, help, quit)"
    )?;
    stdout.flush()?;

    loop {
        write!(stdout, "> ")?;
        stdout.flush()?;

        let line = match reader.next_line().await {
            Ok(Some(line)) => line,
            Ok(None) => break,
            Err(e) => {
                tracing::warn!(error = %e, "repl read failed");
                break;
            }
        };

        match parse_command(&line) {
            ReplAction::Noop => {}
            ReplAction::Print(msg) => {
                if msg == "__status__" {
                    let h = ctx.health();
                    writeln!(
                        stdout,
                        "id={} state={:?} ready={} uptime={}s",
                        h.node_id, h.state, h.ready, h.uptime_secs
                    )?;
                } else {
                    writeln!(stdout, "{msg}")?;
                }
            }
            ReplAction::Shutdown => {
                ctx.request_shutdown(ShutdownReason::Requested);
                writeln!(stdout, "shutdown requested")?;
            }
            ReplAction::Quit => break,
        }
        stdout.flush()?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_input_is_noop() {
        assert_eq!(parse_command(""), ReplAction::Noop);
        assert_eq!(parse_command("   "), ReplAction::Noop);
    }

    #[test]
    fn help_command() {
        assert!(matches!(parse_command("help"), ReplAction::Print(_)));
        assert!(matches!(parse_command("?"), ReplAction::Print(_)));
    }

    #[test]
    fn status_command() {
        assert!(matches!(parse_command("status"), ReplAction::Print(_)));
    }

    #[test]
    fn shutdown_command() {
        assert_eq!(parse_command("shutdown"), ReplAction::Shutdown);
    }

    #[test]
    fn quit_commands() {
        assert_eq!(parse_command("quit"), ReplAction::Quit);
        assert_eq!(parse_command("exit"), ReplAction::Quit);
    }

    #[test]
    fn unknown_command_prints_error() {
        match parse_command("foobar") {
            ReplAction::Print(msg) => assert!(msg.contains("foobar")),
            other => panic!("beklenmedik: {other:?}"),
        }
    }

    #[test]
    fn commands_are_trimmed() {
        assert_eq!(parse_command("  shutdown  "), ReplAction::Shutdown);
        assert_eq!(parse_command("\tquit\n"), ReplAction::Quit);
    }
}
