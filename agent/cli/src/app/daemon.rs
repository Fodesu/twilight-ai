use anyhow::{Context, Result, ensure};
use clap::Subcommand;
use std::{path::PathBuf, process};

#[derive(Subcommand)]
pub enum Command {
    /// Start the server in the background and wait until it is ready.
    Start,
    /// Gracefully stop the server for this configuration.
    Stop,
    /// Gracefully stop the server, then start the current agentd executable.
    Restart,
    /// Show whether the server for this configuration is running.
    Status,
}

pub fn run(
    file: &crate::config::ConfigFile,
    binary: Option<PathBuf>,
    command: Command,
) -> Result<()> {
    let binary = binary.unwrap_or_else(|| {
        std::env::current_exe()
            .ok()
            .map(|path| path.with_file_name("agentd"))
            .filter(|path| path.is_file())
            .unwrap_or_else(|| PathBuf::from("agentd"))
    });
    let action = match command {
        Command::Start => "start",
        Command::Stop => "stop",
        Command::Restart => "restart",
        Command::Status => "status",
    };
    let mut process = process::Command::new(&binary);
    process.arg(action);
    if file.is_explicit() || file.path().exists() {
        process.arg("--config").arg(file.path());
    }
    let status = process.status().with_context(|| {
        format!(
            "execute {}. Set TWILIGHT_AGENTD or use twilight daemon --binary PATH {action}",
            binary.display()
        )
    })?;
    ensure!(status.success(), "agentd {action} failed ({status})");
    Ok(())
}
