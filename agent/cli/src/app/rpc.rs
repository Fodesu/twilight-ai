use anyhow::{Context, Result, bail};
use reqwest::Client;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::sync::mpsc;

const SERVICE: &str = "/twilight.agent.v1.AgentService";
const MAX_FRAME: usize = 8 * 1024 * 1024;

#[derive(Clone, Copy)]
pub struct WatchOptions {
    pub include_pending: bool,
    pub include_turn_completions: bool,
}

impl Default for WatchOptions {
    fn default() -> Self {
        Self {
            include_pending: true,
            include_turn_completions: false,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RpcMethod {
    SetSessionTitle,
    GenerateSessionTitle,
    ListModels,
    GetSessionSettings,
    SetSessionSettings,
    GetStatus,
    ListSessions,
    CreateSession,
    GetTranscript,
    SendMessage,
    CompactSession,
    CancelTurn,
    RespondToTool,
}

impl RpcMethod {
    /// Connect procedure names belong at the transport boundary.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SetSessionTitle => "SetSessionTitle",
            Self::GenerateSessionTitle => "GenerateSessionTitle",
            Self::ListModels => "ListModels",
            Self::GetSessionSettings => "GetSessionSettings",
            Self::SetSessionSettings => "SetSessionSettings",
            Self::GetStatus => "GetStatus",
            Self::ListSessions => "ListSessions",
            Self::CreateSession => "CreateSession",
            Self::GetTranscript => "GetTranscript",
            Self::SendMessage => "SendMessage",
            Self::CompactSession => "CompactSession",
            Self::CancelTurn => "CancelTurn",
            Self::RespondToTool => "RespondToTool",
        }
    }
}

#[derive(Clone)]
pub struct Rpc {
    client: Client,
    endpoint: String,
}

impl Rpc {
    pub fn new(endpoint: String) -> Result<Self> {
        Ok(Self {
            client: Client::builder()
                // The daemon is a direct local connection, independent of
                // provider or operating-system HTTP proxy settings.
                .no_proxy()
                .connect_timeout(Duration::from_secs(3))
                .build()?,
            endpoint: endpoint.trim_end_matches('/').to_owned(),
        })
    }

    pub async fn call(&self, method: RpcMethod, body: Value) -> Result<Value> {
        let method = method.as_str();
        let response = self
            .client
            .post(format!("{}{SERVICE}/{method}", self.endpoint))
            .header("content-type", "application/json")
            .header("connect-protocol-version", "1")
            .timeout(Duration::from_secs(30))
            .json(&body)
            .send()
            .await
            .context("could not reach the local agent server")?;
        let status = response.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            bail!("agentd does not support {method}. Restart agentd with the current binary.");
        }
        let value: Value = response
            .json()
            .await
            .with_context(|| format!("invalid Connect RPC response ({status})"))?;
        if !status.is_success() {
            bail!(
                "{} ({status})",
                value["message"].as_str().unwrap_or("agent request failed")
            );
        }
        Ok(value)
    }

    pub async fn list_sessions(&self) -> Result<Value> {
        let mut sessions = Vec::new();
        let mut after = String::new();
        loop {
            let page = self
                .call(
                    RpcMethod::ListSessions,
                    json!({"limit": 200, "after": after}),
                )
                .await?;
            sessions.extend(
                page["sessions"]
                    .as_array()
                    .context("missing sessions")?
                    .iter()
                    .cloned(),
            );
            if page["hasMore"] != true {
                break;
            }
            let next = page["next"].as_str().context("missing session cursor")?;
            anyhow::ensure!(next > after.as_str(), "session cursor did not advance");
            after = next.to_owned();
        }
        sessions.sort_by(|a, b| {
            b["createdAtUnixMilli"]
                .as_u64()
                .cmp(&a["createdAtUnixMilli"].as_u64())
                .then_with(|| a["sessionId"].as_str().cmp(&b["sessionId"].as_str()))
        });
        Ok(json!({"sessions": sessions, "next": "", "hasMore": false}))
    }

    pub async fn follow(
        &self,
        session: &str,
        mut offset: usize,
        options: WatchOptions,
        tx: &mpsc::Sender<Result<Value, String>>,
    ) {
        loop {
            let (frames_tx, mut frames_rx) = mpsc::channel(128);
            let watch = self.watch(session, offset, options, &frames_tx);
            tokio::pin!(watch);
            let result = loop {
                tokio::select! {
                    result = &mut watch => break result,
                    Some(frame) = frames_rx.recv() => {
                        if let Ok(value) = &frame
                            && value["type"] == "snapshot" {
                            offset = value["nextOffset"].as_u64().unwrap_or(offset as u64) as usize;
                        }
                        if tx.send(frame).await.is_err() { return; }
                    }
                }
            };
            while let Ok(frame) = frames_rx.try_recv() {
                if let Ok(value) = &frame
                    && value["type"] == "snapshot"
                {
                    offset = value["nextOffset"].as_u64().unwrap_or(offset as u64) as usize;
                }
                if tx.send(frame).await.is_err() {
                    return;
                }
            }
            let message = result
                .err()
                .map(|error| error.to_string())
                .unwrap_or_else(|| "agent stream ended".to_owned());
            if tx.send(Err(message)).await.is_err() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    // Connect server streams use a flag byte and a big-endian u32 length.
    // Decode across arbitrary HTTP chunk boundaries and bound frame memory.
    pub async fn watch(
        &self,
        session: &str,
        offset: usize,
        options: WatchOptions,
        tx: &mpsc::Sender<Result<Value, String>>,
    ) -> Result<()> {
        let json = serde_json::to_vec(
            &serde_json::json!({"sessionId": session, "offset": offset, "includePending":options.include_pending, "includeTurnCompletions":options.include_turn_completions}),
        )?;
        let mut body = vec![0];
        body.extend_from_slice(&(json.len() as u32).to_be_bytes());
        body.extend_from_slice(&json);
        let mut response = self
            .client
            .post(format!("{}{SERVICE}/WatchSession", self.endpoint))
            .header("content-type", "application/connect+json")
            .header("connect-protocol-version", "1")
            .body(body)
            .send()
            .await?;
        if !response.status().is_success() {
            bail!(
                "watch failed ({}) {}",
                response.status(),
                response.text().await?
            );
        }
        let mut buffer = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            buffer.extend_from_slice(&chunk);
            let mut consumed = 0;
            while buffer.len().saturating_sub(consumed) >= 5 {
                let flags = buffer[consumed];
                let length =
                    u32::from_be_bytes(buffer[consumed + 1..consumed + 5].try_into()?) as usize;
                if length > MAX_FRAME {
                    bail!("Connect frame exceeds 8 MiB");
                }
                if buffer.len() - consumed < length + 5 {
                    break;
                }
                if flags & 1 != 0 {
                    bail!("unexpected compressed Connect frame");
                }
                let value: Value =
                    serde_json::from_slice(&buffer[consumed + 5..consumed + 5 + length])?;
                consumed += 5 + length;
                if flags & 2 != 0 {
                    if !value["error"].is_null() {
                        bail!("{}", value["error"]);
                    }
                    return Ok(());
                }
                if tx.send(Ok(value)).await.is_err() {
                    return Ok(());
                }
            }
            buffer.drain(..consumed);
            if buffer.len() > MAX_FRAME + 5 {
                bail!("Connect buffer exceeds frame limit");
            }
        }
        bail!("agent stream disconnected")
    }
}
