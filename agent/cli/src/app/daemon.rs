use anyhow::{Context, Result, ensure};
use clap::Subcommand;
use serde_json::json;
use std::{
    path::PathBuf,
    process,
    time::{Duration, Instant},
};

pub use crate::config::is_local_endpoint;
use crate::rpc::{Rpc, RpcMethod};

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

pub async fn ensure_started(
    file: &crate::config::ConfigFile,
    binary: Option<PathBuf>,
    rpc: &Rpc,
) -> Result<()> {
    ensure_started_with(rpc, || run(file, binary, Command::Start)).await
}

async fn ensure_started_with<F>(rpc: &Rpc, start: F) -> Result<()>
where
    F: FnOnce() -> Result<()>,
{
    if ready(rpc).await.is_ok() {
        return Ok(());
    }
    start().context("start agentd automatically")?;
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut last_error = anyhow::anyhow!("agentd did not return a status");
    loop {
        match ready(rpc).await {
            Ok(()) => return Ok(()),
            Err(error) => last_error = error,
        }
        if Instant::now() >= deadline {
            return Err(last_error).context("agentd RPC did not become ready");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn ready(rpc: &Rpc) -> Result<()> {
    tokio::time::timeout(
        Duration::from_secs(2),
        rpc.call(RpcMethod::GetStatus, json!({})),
    )
    .await
    .context("agentd status timed out")??;
    Ok(())
}

pub fn run(
    file: &crate::config::ConfigFile,
    binary: Option<PathBuf>,
    command: Command,
) -> Result<()> {
    let binary = binary
        .or_else(|| std::env::var_os("TWILIGHT_AGENTD").map(PathBuf::from))
        .unwrap_or_else(|| {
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{Read, Write},
        net::{SocketAddr, TcpListener},
        thread,
    };

    fn serve_status(address: SocketAddr) -> thread::JoinHandle<()> {
        let listener = TcpListener::bind(address).unwrap();
        thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0; 4096];
            let _ = stream.read(&mut request).unwrap();
            let response = "{}";
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                response.len(),
                response
            )
            .unwrap();
        })
    }

    #[test]
    fn auto_start_is_limited_to_loopback_endpoints() {
        for (endpoint, expected) in [
            ("http://127.0.0.1:7337", true),
            ("http://localhost:7337", true),
            ("http://[::1]:7337", true),
            ("https://example.com", false),
            ("http://192.0.2.1:7337", false),
            ("not a URL", false),
        ] {
            assert_eq!(is_local_endpoint(endpoint), expected, "{endpoint}");
        }
    }

    #[tokio::test]
    async fn auto_start_runs_only_when_rpc_is_unavailable() {
        let address = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let rpc = Rpc::new(format!("http://{address}")).unwrap();
        let mut started = false;
        let mut server = None;
        ensure_started_with(&rpc, || {
            started = true;
            server = Some(serve_status(address));
            Ok(())
        })
        .await
        .unwrap();
        assert!(started);
        server.unwrap().join().unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let rpc = Rpc::new(format!("http://{address}")).unwrap();
        let server = serve_status(address);
        ensure_started_with(&rpc, || anyhow::bail!("daemon start was not expected"))
            .await
            .unwrap();
        server.join().unwrap();
    }
}
