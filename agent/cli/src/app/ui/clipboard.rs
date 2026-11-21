use base64::{Engine, engine::general_purpose::STANDARD};
use std::{process::Stdio, time::Duration};
use tokio::{io::AsyncWriteExt, process::Command, time::timeout};

pub(super) enum Copied {
    System,
    Terminal(String),
}

/// Desktop clipboard utilities cover local terminals. OSC 52 also works over SSH.
pub(super) async fn copy(text: &str) -> Copied {
    if std::env::var_os("SSH_TTY").is_none() && std::env::var_os("SSH_CONNECTION").is_none() {
        let programs: &[(&str, &[&str])] = if cfg!(target_os = "macos") {
            &[("pbcopy", &[])]
        } else {
            &[
                ("wl-copy", &[]),
                ("xclip", &["-selection", "clipboard"]),
                ("xsel", &["--clipboard", "--input"]),
            ]
        };
        for (program, args) in programs {
            let attempt = async {
                let mut child = Command::new(program)
                    .args(*args)
                    .stdin(Stdio::piped())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .kill_on_drop(true)
                    .spawn()?;
                let mut input = child.stdin.take().expect("piped clipboard stdin");
                input.write_all(text.as_bytes()).await?;
                drop(input);
                Ok::<_, std::io::Error>(child.wait().await?.success())
            };
            if matches!(timeout(Duration::from_secs(2), attempt).await, Ok(Ok(true))) {
                return Copied::System;
            }
        }
    }
    Copied::Terminal(format!("\x1b]52;c;{}\x07", STANDARD.encode(text)))
}
