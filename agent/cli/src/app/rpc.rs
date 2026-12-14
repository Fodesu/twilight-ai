use anyhow::{Context, Result, anyhow, ensure};
use connectrpc::{
    ConnectError, ErrorCode,
    client::{CallOptions, ClientConfig, HttpClient},
};
use rustls::pki_types::{CertificateDer, pem::PemObject};
use serde_json::{Value, json};
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::sync::mpsc;

use crate::proto::twilight::agent::v1::{
    AgentServiceClient, WatchSessionRequest, WatchSessionResponse,
};

const MAX_MESSAGE_SIZE: usize = 8 * 1024 * 1024;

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
    client: AgentServiceClient<HttpClient>,
}

impl Rpc {
    #[cfg(test)]
    pub fn new(endpoint: String) -> Result<Self> {
        Self::new_with_ca(endpoint, None)
    }

    pub fn new_with_ca(endpoint: String, ca: Option<PathBuf>) -> Result<Self> {
        let endpoint = endpoint.trim_end_matches('/').to_owned();
        let parsed = url::Url::parse(&endpoint).context("invalid RPC endpoint")?;
        let uri = endpoint.parse().context("invalid RPC endpoint")?;
        let transport = if parsed.scheme() == "https" {
            let mut roots = rustls::RootCertStore::empty();
            if let Some(path) = ca {
                let certificates = CertificateDer::pem_file_iter(&path)
                    .with_context(|| format!("read local CA {}", path.display()))?;
                let mut count = 0;
                for certificate in certificates {
                    let certificate = certificate
                        .with_context(|| format!("parse local CA {}", path.display()))?;
                    roots
                        .add(certificate)
                        .with_context(|| format!("trust local CA {}", path.display()))?;
                    count += 1;
                }
                ensure!(
                    count > 0,
                    "local CA {} contains no certificates",
                    path.display()
                );
            } else {
                roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            }
            let tls = rustls::ClientConfig::builder()
                .with_root_certificates(roots)
                .with_no_client_auth();
            HttpClient::with_tls(Arc::new(tls))
        } else {
            HttpClient::plaintext()
        };
        let config = ClientConfig::new(uri)
            .json()
            .with_default_max_message_size(MAX_MESSAGE_SIZE);
        Ok(Self {
            client: AgentServiceClient::new(transport, config),
        })
    }

    pub async fn call(&self, method: RpcMethod, body: Value) -> Result<Value> {
        let options = CallOptions::default()
            .with_timeout(Duration::from_secs(30))
            .with_max_message_size(MAX_MESSAGE_SIZE);

        macro_rules! unary {
            ($rpc:ident, $request:ty) => {{
                let request: $request =
                    serde_json::from_value(body.clone()).context("invalid Connect request")?;
                match self.client.$rpc(request, options.clone()).await {
                    Ok(response) => serde_json::to_value(response.into_owned())
                        .context("invalid Connect RPC response")
                        .map(|mut value| {
                            normalize_response(method, &mut value);
                            value
                        }),
                    Err(error) => Err(rpc_error(method.as_str(), error)),
                }
            }};
        }

        match method {
            RpcMethod::SetSessionTitle => unary!(
                set_session_title_with_options,
                crate::proto::twilight::agent::v1::SetSessionTitleRequest
            ),
            RpcMethod::GenerateSessionTitle => unary!(
                generate_session_title_with_options,
                crate::proto::twilight::agent::v1::GenerateSessionTitleRequest
            ),
            RpcMethod::ListModels => unary!(
                list_models_with_options,
                crate::proto::twilight::agent::v1::ListModelsRequest
            ),
            RpcMethod::GetSessionSettings => unary!(
                get_session_settings_with_options,
                crate::proto::twilight::agent::v1::GetSessionSettingsRequest
            ),
            RpcMethod::SetSessionSettings => unary!(
                set_session_settings_with_options,
                crate::proto::twilight::agent::v1::SetSessionSettingsRequest
            ),
            RpcMethod::GetStatus => unary!(
                get_status_with_options,
                crate::proto::twilight::agent::v1::GetStatusRequest
            ),
            RpcMethod::ListSessions => unary!(
                list_sessions_with_options,
                crate::proto::twilight::agent::v1::ListSessionsRequest
            ),
            RpcMethod::CreateSession => unary!(
                create_session_with_options,
                crate::proto::twilight::agent::v1::CreateSessionRequest
            ),
            RpcMethod::GetTranscript => unary!(
                get_transcript_with_options,
                crate::proto::twilight::agent::v1::GetTranscriptRequest
            ),
            RpcMethod::SendMessage => unary!(
                send_message_with_options,
                crate::proto::twilight::agent::v1::SendMessageRequest
            ),
            RpcMethod::CompactSession => unary!(
                compact_session_with_options,
                crate::proto::twilight::agent::v1::CompactSessionRequest
            ),
            RpcMethod::CancelTurn => unary!(
                cancel_turn_with_options,
                crate::proto::twilight::agent::v1::CancelTurnRequest
            ),
            RpcMethod::RespondToTool => unary!(
                respond_to_tool_with_options,
                crate::proto::twilight::agent::v1::RespondToToolRequest
            ),
        }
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

    pub async fn watch(
        &self,
        session: &str,
        offset: usize,
        options: WatchOptions,
        tx: &mpsc::Sender<Result<Value, String>>,
    ) -> Result<()> {
        let request: WatchSessionRequest = serde_json::from_value(json!({
            "sessionId": session,
            "offset": offset,
            "includePending": options.include_pending,
            "includeTurnCompletions": options.include_turn_completions,
        }))
        .context("invalid WatchSession request")?;
        let stream_options = CallOptions::default().with_max_message_size(MAX_MESSAGE_SIZE);
        let mut stream = self
            .client
            .watch_session_with_options(request, stream_options)
            .await
            .map_err(|error| rpc_error("WatchSession", error))?;
        while let Some(frame) = stream
            .message::<WatchSessionResponse>()
            .await
            .map_err(|error| rpc_error("WatchSession", error))?
        {
            let mut value = serde_json::to_value(frame.to_owned_message())
                .context("invalid Connect stream response")?;
            let event = value
                .as_object_mut()
                .context("invalid WatchSession response")?;
            let event_type = event
                .get("type")
                .and_then(Value::as_str)
                .context("missing WatchSession event type")?
                .to_owned();
            let nested = event
                .remove(match event_type.as_str() {
                    "snapshot" => "snapshot",
                    "progress" => "progress",
                    _ => anyhow::bail!("unknown WatchSession event type"),
                })
                .context("missing WatchSession event payload")?;
            let mut flattened = nested
                .as_object()
                .context("invalid WatchSession event payload")?
                .clone();
            flattened.insert("type".to_owned(), Value::String(event_type));
            value = Value::Object(flattened);
            if value["type"] == "snapshot" {
                normalize_transcript(&mut value);
            }
            if tx.send(Ok(value)).await.is_err() {
                return Ok(());
            }
        }
        Ok(())
    }
}

fn normalize_response(method: RpcMethod, value: &mut Value) {
    match method {
        RpcMethod::ListModels => ensure_array(value, "models"),
        RpcMethod::ListSessions => ensure_array(value, "sessions"),
        RpcMethod::GetTranscript => normalize_transcript(value),
        _ => {}
    }
}

fn normalize_transcript(value: &mut Value) {
    for field in ["entries", "responses", "compactions", "backgroundShells"] {
        ensure_array(value, field);
    }
    if let Some(entries) = value["entries"].as_array_mut() {
        for entry in entries {
            ensure_array(entry, "calls");
        }
    }
    ensure_array(&mut value["inbox"], "items");
    ensure_array(&mut value["activity"], "toolNames");
}

fn ensure_array(value: &mut Value, field: &str) {
    let object = match value {
        Value::Object(object) => object,
        _ => return,
    };
    if !object.contains_key(field) {
        object.insert(field.to_owned(), Value::Array(Vec::new()));
    }
}

fn rpc_error(method: &str, error: ConnectError) -> anyhow::Error {
    if error.code == ErrorCode::NotFound {
        return anyhow!(
            "agentd does not support {method}. Restart agentd with the current binary."
        );
    }
    anyhow!(
        "{} ({})",
        error.message.as_deref().unwrap_or("agent request failed"),
        error.code.as_str()
    )
}
