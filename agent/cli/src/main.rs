mod app;

mod proto {
    connectrpc::include_generated!();
}

pub(crate) use app::{activity, commands, config, daemon, rpc, theme, transcript, ui};

use anyhow::{Context, Result, bail};
use clap::{CommandFactory, Parser, Subcommand, ValueHint};
use rpc::{Rpc, RpcMethod};
use serde_json::json;
use std::{
    process::Command as ProcessCommand,
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::mpsc;

#[derive(Parser)]
#[command(name = "twilight", version, about = "Local coding agent")]
struct Cli {
    #[arg(long, env = "TWILIGHT_AGENT_CONFIG", global = true, value_hint = ValueHint::FilePath)]
    config: Option<std::path::PathBuf>,
    #[arg(long, env = "TWILIGHT_AGENT_RPC", global = true, value_hint = ValueHint::Url)]
    rpc: Option<String>,
    #[arg(long, env = "TWILIGHT_AGENT_SESSION", global = true, value_hint = ValueHint::Other)]
    session: Option<String>,
    #[command(subcommand)]
    command: Option<Command>,
}
#[derive(Subcommand)]
enum Command {
    /// Generate shell completions for the CLI.
    Completions {
        #[arg(value_enum)]
        shell: clap_complete::Shell,
    },
    /// Save a provider API key locally. Works while agentd is stopped.
    Login(config::Login),
    /// Remove the saved key for the active provider connection.
    Logout,
    /// Manage shared client and daemon configuration.
    Config {
        #[command(subcommand)]
        command: config::ConfigCommand,
    },
    /// Start, stop, restart, or inspect the local background server.
    Daemon {
        /// Path to agentd. Defaults to the sibling executable or PATH.
        #[arg(long, global = true, env = "TWILIGHT_AGENTD", value_hint = ValueHint::ExecutablePath)]
        binary: Option<std::path::PathBuf>,
        #[command(subcommand)]
        command: daemon::Command,
    },
    Status,
    New,
    Sessions,
    /// Search saved sessions and resume one.
    Resume {
        #[arg(value_name = "SESSION_ID", value_hint = ValueHint::Other)]
        session_id: Option<String>,
    },
    Tui,
    /// Run a prompt and stream the answer. Reuse a session with --session.
    Run {
        prompt: String,
        /// Approve all requested tool executions for this invocation.
        #[arg(long)]
        yes: bool,
        /// Print Connect event JSON, one event per line.
        #[arg(long)]
        json: bool,
    },
    /// Submit input without waiting. Active turns use it in the next model call.
    Send {
        text: String,
        #[arg(long, help = "Use the active turn's next model call (the default)")]
        steer: bool,
        /// Defer the input until the next turn.
        #[arg(long, conflicts_with = "steer")]
        queue: bool,
    },
    Transcript,
    Cancel,
    /// Resolve one pending tool approval.
    Approve {
        response_id: String,
        #[arg(long)]
        reject: bool,
    },
    Search {
        #[arg(short, long)]
        pattern: String,
        #[arg(short, long, default_value = "rust")]
        lang: String,
        #[arg(default_value = ".", value_hint = ValueHint::AnyPath)]
        path: String,
    },
}

pub fn input_id() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!(
        "cli-{}-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}
async fn session(rpc: &Rpc, existing: Option<String>) -> Result<String> {
    match existing {
        Some(session) => Ok(session),
        None => Ok(
            rpc.call(RpcMethod::CreateSession, json!({})).await?["sessionId"]
                .as_str()
                .context("missing sessionId")?
                .to_owned(),
        ),
    }
}
#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let command = cli.command.unwrap_or(Command::Tui);
    if let Command::Completions { shell } = command {
        clap_complete::generate(
            shell,
            &mut Cli::command(),
            "twilight",
            &mut std::io::stdout(),
        );
        return Ok(());
    }
    let file = config::ConfigFile::new(cli.config)?;
    match command {
        Command::Login(args) => return file.login(args),
        Command::Logout => return file.logout(),
        Command::Config { command } => return file.command(command),
        Command::Daemon { binary, command } => return daemon::run(&file, binary, command),
        _ => {}
    }
    let mut settings = file.load(false)?;
    settings.resolve(cli.rpc)?;
    settings.validate()?;
    let auto_start = matches!(&command, Command::Tui | Command::Resume { .. })
        && daemon::is_local_endpoint(&settings.rpc);
    let local_ca = (settings.tls.enabled && daemon::is_local_endpoint(&settings.rpc)).then(|| {
        file.path()
            .parent()
            .expect("configuration path has a parent")
            .join("tls/ca.pem")
    });
    if auto_start && local_ca.as_ref().is_some_and(|path| !path.exists()) {
        daemon::run(&file, None, daemon::Command::Start)
            .context("start agentd to create the local CA")?;
    }
    let rpc = Rpc::new_with_ca(settings.rpc, local_ca)?;
    if auto_start {
        daemon::ensure_started(&file, None, &rpc).await?;
    }
    match command {
        Command::Completions { .. }
        | Command::Login(_)
        | Command::Logout
        | Command::Daemon { .. }
        | Command::Config { .. } => unreachable!(),
        Command::Status => {
            let status = rpc.call(RpcMethod::GetStatus, json!({})).await?;
            println!("{}", serde_json::to_string_pretty(&status)?);
        }
        Command::New => println!("{}", session(&rpc, None).await?),
        Command::Sessions => {
            let sessions = rpc.list_sessions().await?;
            println!("{}", serde_json::to_string_pretty(&sessions)?);
        }
        Command::Tui => {
            let start = cli.session.map_or_else(
                || match settings.tui.startup_session {
                    ui::StartupSession::New => ui::Start::New,
                    ui::StartupSession::ResumeLatest => ui::Start::Latest,
                },
                ui::Start::Session,
            );
            let mut terminal = ratatui::init();
            let result = ui::run(
                &mut terminal,
                rpc,
                start,
                settings.tui,
                settings.context_window,
                file,
            )
            .await;
            ratatui::restore();
            result?;
        }
        Command::Resume { session_id } => {
            let mut terminal = ratatui::init();
            let result = async {
                let session = match session_id.or(cli.session) {
                    Some(session) => Some(session),
                    None => {
                        ui::pick_session(
                            &mut terminal,
                            &rpc,
                            std::env::var("TWILIGHT_AGENT_THEME")
                                .ok()
                                .and_then(|name| theme::Theme::parse(&name))
                                .or(settings.tui.theme)
                                .unwrap_or_else(theme::Theme::load),
                        )
                        .await?
                    }
                };
                if let Some(session) = session {
                    ui::run(
                        &mut terminal,
                        rpc,
                        ui::Start::Session(session),
                        settings.tui,
                        settings.context_window,
                        file,
                    )
                    .await?;
                }
                Ok::<_, anyhow::Error>(())
            }
            .await;
            ratatui::restore();
            result?;
        }
        Command::Run {
            prompt,
            yes,
            json: json_output,
        } => {
            let status = rpc.call(RpcMethod::GetStatus, json!({})).await?;
            if status["providerConfigured"] != true {
                bail!(
                    "configure a model with twilight login --model MODEL_ID, then restart agentd"
                );
            }
            let session = session(&rpc, cli.session).await?;
            eprintln!("session {session}");
            // Start after existing history, retaining only new turn output.
            let mut offset = 0;
            loop {
                let page = rpc
                    .call(
                        RpcMethod::GetTranscript,
                        json!({
                            "sessionId": session, "offset": offset, "limit": 1000
                        }),
                    )
                    .await?;
                offset = page["nextOffset"].as_u64().unwrap_or(0) as usize;
                if page["hasMore"] != true {
                    break;
                }
            }
            rpc.call(
                RpcMethod::SendMessage,
                json!({
                    "sessionId": session, "text": prompt, "inputId": input_id()
                }),
            )
            .await?;
            let (tx, mut rx) = mpsc::channel(128);
            let watcher_rpc = rpc.clone();
            let watcher_session = session.clone();
            let task = tokio::spawn(async move {
                watcher_rpc
                    .follow(&watcher_session, offset, rpc::WatchOptions::default(), &tx)
                    .await;
            });
            let result = run_events(&rpc, &session, &mut rx, yes, json_output).await;
            task.abort();
            result?;
        }
        Command::Send {
            text,
            steer: _,
            queue,
        } => {
            let session = session(&rpc, cli.session).await?;
            let placement = if queue { "next" } else { "steer" };
            let result = rpc
                .call(
                    RpcMethod::SendMessage,
                    json!({
                        "sessionId": session, "text": text, "inputId": input_id(),
                        "placement": placement
                    }),
                )
                .await?;
            println!("{result}");
            eprintln!("session {session}");
        }
        Command::Transcript => {
            let session = cli.session.context("--session is required")?;
            let mut offset = 0;
            loop {
                let page = rpc
                    .call(
                        RpcMethod::GetTranscript,
                        json!({
                            "sessionId": session, "offset": offset, "limit": 200
                        }),
                    )
                    .await?;
                for entry in page["entries"].as_array().into_iter().flatten() {
                    println!(
                        "{}\n{}\n",
                        entry["kind"].as_str().unwrap_or(""),
                        entry["text"].as_str().unwrap_or("")
                    );
                }
                offset = page["nextOffset"].as_u64().unwrap_or(0);
                if page["hasMore"] != true {
                    break;
                }
            }
        }
        Command::Cancel => {
            let session = cli.session.context("--session is required")?;
            let result = rpc
                .call(RpcMethod::CancelTurn, json!({"sessionId": session}))
                .await?;
            println!("{result}");
        }
        Command::Approve {
            response_id,
            reject,
        } => {
            let session = cli.session.context("--session is required")?;
            let result = rpc
                .call(
                    RpcMethod::RespondToTool,
                    json!({
                        "sessionId": session, "responseId": response_id, "approved": !reject
                    }),
                )
                .await?;
            println!("{result}");
        }
        Command::Search {
            pattern,
            lang,
            path,
        } => {
            let output = ProcessCommand::new("ast-grep")
                .args(["run", "--pattern", &pattern, "--lang", &lang, "--", &path])
                .output()
                .context("install ast-grep to use structural search")?;
            print!("{}", String::from_utf8_lossy(&output.stdout));
            if !output.status.success() {
                eprint!("{}", String::from_utf8_lossy(&output.stderr));
                std::process::exit(output.status.code().unwrap_or(1));
            }
        }
    }
    Ok(())
}

async fn run_events(
    rpc: &Rpc,
    session: &str,
    rx: &mut mpsc::Receiver<Result<serde_json::Value, String>>,
    yes: bool,
    json_output: bool,
) -> Result<()> {
    let mut approved = std::collections::HashSet::new();
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                rpc.call(RpcMethod::CancelTurn, json!({"sessionId": session})).await?;
                bail!("cancelled");
            }
            event = rx.recv() => {
                let value = match event.context("agent stream ended")? {
                    Ok(value) => value,
                    Err(error) => {
                        eprintln!("{error} · reconnecting");
                        continue;
                    }
                };
                if json_output {
                    println!("{value}");
                }
                if value["type"] != "snapshot" {
                    continue;
                }
                if !json_output {
                    for entry in value["entries"].as_array().into_iter().flatten() {
                        if entry["kind"] == "assistant"
                            && let Some(text) = entry["text"].as_str().filter(|s| !s.is_empty()) {
                            println!("{text}");
                        }
                    }
                }
                for approval in value["responses"].as_array().into_iter().flatten() {
                    let id = approval["id"].as_str().context("approval has no ID")?;
                    if !yes {
                        bail!("approval pending in session {session}\n{}\nUse --session {session} approve {id}", approval["payload"]);
                    }
                    if approved.insert(id.to_owned()) {
                        rpc.call(RpcMethod::RespondToTool, json!({
                            "sessionId": session, "responseId": id, "approved": true
                        })).await?;
                    }
                }
                if value["status"] == "error" {
                    bail!("{}", value["error"]);
                }
                if value["status"] == "idle" && value["hasMore"] != true {
                    return Ok(());
                }
            }
        }
    }
}
