use crate::{
    commands::{self, Menu},
    theme::Theme,
};
use crate::{
    input_id,
    rpc::{Rpc, RpcMethod},
    transcript::Transcript,
};
use anyhow::{Context, Result};
use crossterm::SynchronizedUpdate;
use crossterm::event::{self, Event, KeyEventKind};
use ratatui::{DefaultTerminal, widgets::ListState};
use serde_json::{Value, json};
use std::{
    cell::RefCell,
    collections::{HashMap, HashSet},
    time::{Duration, Instant},
};
use tokio::sync::mpsc;
mod activity;
mod approval;
mod clipboard;
mod editor;
#[cfg(test)]
mod features;
mod inbox;
mod input;
mod items;
mod layout;
mod selection;
mod shells;
mod status;
mod terminal;
mod view;
mod warnings;

use editor::Editor;
pub use layout::{MouseMode, StartupSession, StatusPosition, TuiConfig};
use status::StatusContent;
use warnings::Warnings;

const PROVIDER_WARNING: &str =
    "Configure a model with twilight login --model MODEL_ID, then restart agentd";

pub enum Start {
    New,
    Session(String),
    ResumePicker,
    Latest,
}

#[derive(Default)]
struct App {
    theme: Theme,
    terminal_background: Option<(u8, u8, u8)>,
    layout: TuiConfig,
    config_file: Option<crate::config::ConfigFile>,
    selection: selection::Selection,
    pressed_item: Option<crate::transcript::ItemId>,
    pending_copy: Option<String>,
    settings: Value,
    search: RefCell<commands::Search>,
    models: Vec<Value>,
    models_loading: bool,
    session_id: String,
    selecting_session: bool,
    sessions: Vec<Value>,
    sessions_loading: bool,
    sessions_error: bool,
    menu_state: ListState,
    menu_dismissed: bool,
    help_open: bool,
    notice: String,
    notice_until: Option<Instant>,
    workspace: String,
    title: String,
    title_preview: String,
    title_revision: u64,
    title_requested: bool,
    warnings: Warnings,
    transcript: Transcript,
    inbox: inbox::Inbox,
    shells: shells::ShellPanel,
    item_interaction: items::ItemInteraction,
    seen: HashSet<String>,
    editor: Editor,
    cursor_blink: terminal::CursorBlink,
    history: Vec<String>,
    history_index: usize,
    draft: Option<Editor>,
    status: String,
    running: bool,
    activity: activity::Activity,
    approvals: Vec<Value>,
    approval_pane: approval::ApprovalPane,
    progress_sequences: HashMap<String, (u64, u64)>,
    dirty: bool,
    offset: usize,
    sending: bool,
    quit: bool,
}
impl App {
    fn notify(&mut self, text: impl Into<String>) {
        self.notify_for(text, Duration::from_secs(5));
    }

    fn notify_for(&mut self, text: impl Into<String>, duration: Duration) {
        self.notice = text.into();
        self.notice_until = Some(Instant::now() + duration);
    }
    fn warn(&mut self, source: &str, text: impl AsRef<str>) {
        self.warnings.update(source, text.as_ref());
    }
    fn status_content(&self) -> StatusContent<'_> {
        let hint = if !self.notice.is_empty() {
            self.notice.as_str()
        } else {
            "?"
        };
        let title = if self.selecting_session {
            "Resume session"
        } else if !self.title.is_empty() {
            self.title.as_str()
        } else if !self.title_preview.is_empty() {
            self.title_preview.as_str()
        } else {
            "New session"
        };
        StatusContent {
            model: self.settings["model"]
                .as_str()
                .filter(|model| !model.is_empty())
                .unwrap_or("No model"),
            effort: self.settings["effort"].as_str().unwrap_or_default(),
            workspace: &self.workspace,
            title,
            hint,
            warning_count: self.warnings.len(),
        }
    }
    fn update_title(&mut self, value: &Value) {
        if let Some(title) = value["title"].as_str() {
            let revision = value["titleRevision"].as_u64().unwrap_or(0);
            if revision >= self.title_revision {
                self.title = title.into();
                self.title_revision = revision;
            }
        }
    }
    fn menu(&self) -> Option<(Menu, Vec<commands::Choice>)> {
        if self.menu_dismissed || !self.approvals.is_empty() {
            return None;
        }
        let session_query = if self.selecting_session {
            Some(self.editor.text.as_str())
        } else {
            self.editor.text.strip_prefix("/resume ")
        };
        if let Some(query) = session_query
            && !query.contains('\n')
        {
            return Some((
                Menu::Sessions,
                self.search
                    .borrow_mut()
                    .sessions(&self.sessions, query, &self.session_id),
            ));
        }
        self.search.borrow_mut().choices(
            &self.editor.text,
            &self.models,
            &self.settings,
            self.theme,
            self.layout,
        )
    }
    fn visible_theme(&self) -> Theme {
        if let Some((Menu::Themes | Menu::SettingValues(commands::Setting::Theme), items)) =
            self.menu()
            && let Some(item) = items.get(
                self.menu_state
                    .selected()
                    .unwrap_or(0)
                    .min(items.len().saturating_sub(1)),
            )
        {
            return Theme::parse(&item.value).unwrap_or(self.theme);
        }
        self.theme
    }
    fn visible_palette(&self) -> crate::theme::Palette {
        self.visible_theme()
            .palette_for_terminal(self.terminal_background)
    }

    fn configure(&mut self, setting: commands::Setting, value: &str) -> Result<()> {
        use commands::Setting;
        let mut config = self.layout;
        let saved_value = match setting {
            Setting::Theme => {
                let theme = Theme::parse(value).context("Choose a theme from /settings theme")?;
                config.theme = Some(theme);
                json!(theme)
            }
            Setting::StatusPosition => {
                config.status_position = serde_json::from_value(json!(value))?;
                json!(config.status_position)
            }
            Setting::MouseMode => {
                config.mouse_mode = serde_json::from_value(json!(value))?;
                json!(config.mouse_mode)
            }
            Setting::CopyOnSelect => {
                config.copy_on_select = match value {
                    "on" | "true" => true,
                    "off" | "false" => false,
                    _ => anyhow::bail!("Choose on or off"),
                };
                json!(config.copy_on_select)
            }
            Setting::StartupSession => {
                config.startup_session = serde_json::from_value(json!(value))?;
                json!(config.startup_session)
            }
        };
        if let Some(file) = &self.config_file {
            file.save_tui_setting(setting.key(), saved_value)?;
        }
        self.layout = config;
        if let Some(theme) = config.theme {
            self.theme = theme;
        }
        self.selection.clear();
        Ok(())
    }
}
enum Update {
    Clipboard(clipboard::Copied),
    Stream {
        session: String,
        frame: Result<Value, String>,
    },
    Action {
        session: String,
        method: RpcMethod,
        result: Result<Value, String>,
        draft: Option<String>,
        response_id: Option<String>,
    },
}

fn watch(rpc: Rpc, session: String, tx: mpsc::Sender<Update>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let (frames_tx, mut frames_rx) = mpsc::channel(128);
        let follow = rpc.follow(
            &session,
            0,
            crate::rpc::WatchOptions {
                include_pending: false,
                include_turn_completions: true,
            },
            &frames_tx,
        );
        tokio::pin!(follow);
        loop {
            tokio::select! {
                _ = &mut follow => return,
                Some(frame) = frames_rx.recv() => {
                    if tx.send(Update::Stream { session: session.clone(), frame }).await.is_err() { return; }
                }
            }
        }
    })
}

fn action(
    rpc: &Rpc,
    session: &str,
    method: RpcMethod,
    mut body: Value,
    tx: &mpsc::Sender<Update>,
    draft: Option<String>,
) {
    if body.get("sessionId").is_none() {
        body["sessionId"] = json!(session);
    }
    let rpc = rpc.clone();
    let tx = tx.clone();
    let session = session.to_owned();
    let response_id = body["responseId"].as_str().map(str::to_owned);
    tokio::spawn(async move {
        let result = if method == RpcMethod::ListSessions {
            rpc.list_sessions().await
        } else {
            rpc.call(method, body).await
        }
        .map_err(|error| error.to_string());
        let _ = tx
            .send(Update::Action {
                session,
                method,
                result,
                draft,
                response_id,
            })
            .await;
    });
}

pub async fn run(
    terminal: &mut DefaultTerminal,
    rpc: Rpc,
    start: Start,
    layout: TuiConfig,
    config_file: crate::config::ConfigFile,
) -> Result<()> {
    let status = rpc.call(RpcMethod::GetStatus, json!({})).await?;
    let selecting_session = matches!(start, Start::ResumePicker);
    let mut session = match start {
        Start::Session(id) => id,
        Start::ResumePicker => String::new(),
        Start::Latest => latest_session(&rpc).await?,
        Start::New => rpc.call(RpcMethod::CreateSession, json!({})).await?["sessionId"]
            .as_str()
            .context("server returned no sessionId")?
            .to_owned(),
    };
    let (tx, mut rx) = mpsc::channel(128);
    let mut app = App {
        session_id: session.clone(),
        selecting_session,
        theme: std::env::var("TWILIGHT_AGENT_THEME")
            .ok()
            .and_then(|name| Theme::parse(&name))
            .or(layout.theme)
            .unwrap_or_else(Theme::load),
        layout,
        config_file: Some(config_file),
        workspace: display_workspace(status["workspace"].as_str().unwrap_or_default()),
        settings: if selecting_session {
            json!({})
        } else {
            rpc.call(RpcMethod::GetSessionSettings, json!({"sessionId":session}))
                .await?
        },
        menu_state: ListState::default().with_selected(Some(0)),
        status: if status["providerConfigured"] == true {
            "Connecting…".into()
        } else {
            "idle".into()
        },
        dirty: true,
        ..App::default()
    };
    if status["providerConfigured"] != true {
        app.warn("provider", PROVIDER_WARNING);
    }
    let mut stream = if app.selecting_session {
        app.sessions_loading = true;
        action(
            &rpc,
            &session,
            RpcMethod::ListSessions,
            json!({}),
            &tx,
            None,
        );
        None
    } else {
        Some(watch(rpc.clone(), session.clone(), tx.clone()))
    };
    app.transcript.tail();
    let mut _input_modes = terminal::InputModes::enter()?;
    let probe = _input_modes.probe_default_background()?;
    app.terminal_background = probe.background;
    let mut pending_events = probe.pending_events;
    while !app.quit {
        for _ in 0..64 {
            let Ok(update) = rx.try_recv() else {
                break;
            };
            match update {
                Update::Clipboard(copied) => {
                    match copied {
                        clipboard::Copied::System => app.notify("Copied selection"),
                        clipboard::Copied::Terminal(sequence) => {
                            use std::io::Write;
                            std::io::stdout().write_all(sequence.as_bytes())?;
                            std::io::stdout().flush()?;
                            app.notify("Clipboard request sent to terminal");
                        }
                    }
                    app.dirty = true;
                }
                Update::Stream {
                    session: source,
                    frame,
                } => {
                    if source != session {
                        continue;
                    }
                    match frame {
                        Ok(value) => apply(&mut app, value),
                        Err(error) => {
                            app.status = "reconnecting".into();
                            app.warn("connection", error);
                        }
                    }
                }
                Update::Action {
                    session: source,
                    method,
                    result,
                    draft,
                    response_id,
                } => {
                    if source != session && method != RpcMethod::ListModels {
                        continue;
                    }
                    if method == RpcMethod::SendMessage {
                        app.sending = false;
                    }
                    match result {
                        Ok(value) => {
                            if method == RpcMethod::CreateSession
                                || method == RpcMethod::GetTranscript
                            {
                                if let Some(stream) = stream.take() {
                                    stream.abort();
                                }
                                session =
                                    value["sessionId"].as_str().unwrap_or_default().to_owned();
                                app.session_id = session.clone();
                                app.selecting_session = false;
                                app.sessions_loading = false;
                                app.transcript = Transcript::default();
                                app.inbox = inbox::Inbox::default();
                                app.selection.clear();
                                app.transcript.tail();
                                app.seen.clear();
                                app.offset = 0;
                                app.approvals.clear();
                                app.approval_pane = approval::ApprovalPane::default();
                                app.shells = shells::ShellPanel::default();
                                app.history.clear();
                                app.history_index = 0;
                                app.draft = None;
                                app.sending = false;
                                app.running = false;
                                app.activity = activity::Activity::default();
                                app.progress_sequences.clear();
                                app.title.clear();
                                app.title_preview.clear();
                                app.title_revision = 0;
                                app.title_requested = false;
                                app.warnings = Warnings::default();
                                app.notice.clear();
                                stream = Some(watch(rpc.clone(), session.clone(), tx.clone()));
                            }
                            if method == RpcMethod::ListModels {
                                app.models_loading = false;
                                app.models =
                                    value["models"].as_array().cloned().unwrap_or_default();
                            }
                            app.warn(
                                method.as_str(),
                                value["warning"].as_str().unwrap_or_default(),
                            );
                            if method == RpcMethod::SetSessionTitle
                                || method == RpcMethod::GenerateSessionTitle
                            {
                                app.update_title(&value);
                                if method == RpcMethod::SetSessionTitle {
                                    app.warn(RpcMethod::GenerateSessionTitle.as_str(), "");
                                    app.notify("Session title saved");
                                }
                            }
                            if method == RpcMethod::SetSessionSettings {
                                app.settings = value.clone();
                                app.notify("Session settings saved · applies to new turns");
                            }
                            if method == RpcMethod::ListSessions {
                                app.sessions_loading = false;
                                app.sessions =
                                    value["sessions"].as_array().cloned().unwrap_or_default();
                            }
                            if let Some(status) = value["status"].as_str() {
                                app.status = status.to_owned();
                            }
                        }
                        Err(error) => {
                            if let Some(id) = response_id {
                                app.approval_pane.retry(&id);
                            }
                            if method == RpcMethod::ListModels {
                                app.models_loading = false;
                            }
                            if method == RpcMethod::ListSessions {
                                app.sessions_loading = false;
                                app.sessions_error = true;
                            }
                            app.warn(method.as_str(), error);
                            app.warnings.open = true;
                            app.notice.clear();
                            app.notice_until = None;
                            if let Some(draft) = draft
                                && app.editor.text.is_empty()
                            {
                                app.editor.replace(if app.selecting_session {
                                    draft.strip_prefix("/resume ").unwrap_or(&draft).to_owned()
                                } else {
                                    draft
                                });
                            }
                        }
                    }
                }
            }
            app.dirty = true;
        }
        if app.title.is_empty()
            && !app.title_requested
            && !app.history.is_empty()
            && !app.sending
            && app.status == "idle"
        {
            app.title_requested = true;
            action(
                &rpc,
                &session,
                RpcMethod::GenerateSessionTitle,
                json!({}),
                &tx,
                None,
            );
        }
        if app
            .notice_until
            .is_some_and(|until| Instant::now() >= until)
        {
            app.notice.clear();
            app.notice_until = None;
            app.dirty = true;
        }
        app.dirty |= app.shells.tick(Instant::now());
        app.dirty |= app.activity.tick();
        app.dirty |= app.transcript.tick(std::time::Instant::now());
        app.dirty |= app.cursor_blink.tick(
            !app.warnings.open && app.approvals.is_empty(),
            Instant::now(),
        );
        _input_modes.set_mouse_mode(app.layout.mouse_mode)?;
        if let Some(text) = app.pending_copy.take() {
            let tx = tx.clone();
            tokio::spawn(async move {
                let copied = clipboard::copy(&text).await;
                let _ = tx.send(Update::Clipboard(copied)).await;
            });
        }
        if app.dirty {
            std::io::stdout().sync_update(|_| {
                terminal
                    .draw(|frame| view::draw(frame, &mut app))
                    .map(|_| ())
            })??;
            app.dirty = false;
        }
        let event = if let Some(event) = pending_events.pop_front() {
            event
        } else {
            if !event::poll(Duration::from_millis(16))? {
                continue;
            }
            event::read()?
        };
        let old_text = app.editor.text.clone();
        match event {
            Event::Resize(_, _) => app.dirty = true,
            Event::Paste(text) if !app.warnings.open && app.approvals.is_empty() => {
                app.editor.insert(&text);
                app.cursor_blink.reset(Instant::now());
                app.dirty = true;
            }
            Event::Mouse(mouse) => input::handle_mouse(&mut app, mouse, &rpc, &session, &tx),
            Event::Key(key)
                if key.kind == KeyEventKind::Press || key.kind == KeyEventKind::Repeat =>
            {
                input::handle_key(&mut app, key, &rpc, &session, &tx);
                if !app.warnings.open && app.approvals.is_empty() {
                    app.cursor_blink.reset(Instant::now());
                }
                app.dirty = true;
            }
            _ => {}
        }
        if app.editor.text != old_text {
            app.menu_state = ListState::default().with_selected(Some(0));
            app.menu_dismissed = false;
        }
        if !app.selecting_session
            && app.editor.text.starts_with("/model")
            && !old_text.starts_with("/model")
            && !app.models_loading
        {
            app.models_loading = true;
            action(&rpc, &session, RpcMethod::ListModels, json!({}), &tx, None);
        }
        if !app.selecting_session
            && app.editor.text.starts_with("/resume ")
            && !old_text.starts_with("/resume ")
            && !app.sessions_loading
        {
            app.sessions.clear();
            app.sessions_loading = true;
            app.sessions_error = false;
            action(
                &rpc,
                &session,
                RpcMethod::ListSessions,
                json!({}),
                &tx,
                None,
            );
        }
    }
    if let Some(stream) = stream {
        stream.abort();
    }
    Ok(())
}

async fn latest_session(rpc: &Rpc) -> Result<String> {
    if let Some(id) = rpc
        .list_sessions()
        .await?
        .get("sessions")
        .and_then(Value::as_array)
        .and_then(|sessions| sessions.first())
        .and_then(|session| session["sessionId"].as_str())
    {
        return Ok(id.to_owned());
    }
    rpc.call(RpcMethod::CreateSession, json!({})).await?["sessionId"]
        .as_str()
        .context("server returned no sessionId")
        .map(str::to_owned)
}

fn apply(app: &mut App, value: Value) {
    if value["type"] == "progress" {
        let key = value["effect"].as_str().unwrap_or_default().to_owned();
        let step = value["stepId"].as_str().unwrap_or_default();
        if value["ownerKind"] != "turn"
            || step.is_empty()
            || !app.running
            || app.seen.contains(&format!("assistant/{step}"))
        {
            return;
        }
        let stamp = (
            value["generation"].as_u64().unwrap_or(0),
            value["sequence"].as_u64().unwrap_or(0),
        );
        if app
            .progress_sequences
            .get(&key)
            .is_some_and(|seen| *seen >= stamp)
        {
            return;
        }
        if app.progress_sequences.len() >= 512 && !app.progress_sequences.contains_key(&key) {
            app.progress_sequences.clear();
        }
        app.progress_sequences.insert(key.clone(), stamp);
        match value["kind"].as_str().unwrap_or_default() {
            "model_text_delta" => {
                app.activity.stream(step, false);
                app.transcript.stream_delta(
                    step,
                    &format!("{key}/{}", stamp.0),
                    value["payload"].as_str().unwrap_or_default(),
                );
            }
            "reset" => {
                app.activity.stream(step, true);
                app.transcript.reset_stream(step);
            }
            _ => {}
        }
        return;
    }
    if value["type"] != "snapshot" {
        return;
    }
    app.warn("connection", "");
    app.inbox.sync(&value["inbox"]);
    app.shells.sync(&value["backgroundShells"]);
    app.update_title(&value);
    if value["settings"].is_object() {
        app.settings = value["settings"].clone();
        if app.settings["model"]
            .as_str()
            .unwrap_or_default()
            .is_empty()
        {
            app.warn("provider", PROVIDER_WARNING);
        } else {
            app.warn("provider", "");
        }
    }
    for entry in value["entries"].as_array().into_iter().flatten() {
        let id = entry["id"].as_str().unwrap_or_default();
        let kind = entry["kind"].as_str().unwrap_or_default();
        if !app.seen.insert(format!("{kind}/{id}")) {
            continue;
        }
        let role = match kind {
            "input" => "you",
            "assistant" => "agent",
            "tool_result" => "tool",
            other => other,
        };
        let text = entry["text"].as_str().unwrap_or_default();
        if role == "you" {
            if app.history.is_empty() {
                app.title_preview = text
                    .chars()
                    .take(48)
                    .map(|ch| if ch.is_control() { ' ' } else { ch })
                    .collect();
            }
            let at_latest = app.history_index == app.history.len();
            app.history.push(text.to_owned());
            if at_latest {
                app.history_index = app.history.len();
            }
        }
        if kind == "assistant" {
            app.transcript.commit_stream(id, text);
        } else if kind == "turn_failed" {
            app.transcript.turn_failed(text);
        } else if kind == "turn_completed" {
            if let Ok(activity) =
                serde_json::from_value::<crate::activity::TurnActivity>(entry["activity"].clone())
                && let Some(text) = activity.completion(chrono::Utc::now().timestamp_millis())
            {
                app.transcript.turn_completed(&text);
            }
        } else if kind == "summary" {
            let compact_id = entry["compactId"]
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| format!("summary/{id}"));
            app.transcript
                .compact(&compact_id, crate::transcript::CompactStatus::Applied, text);
        } else if kind == "tool_result" {
            app.transcript.tool_result(
                entry["callId"].as_str().unwrap_or(id),
                entry["status"].as_str().unwrap_or("unknown"),
                text,
            );
        } else if !text.is_empty() {
            app.transcript.append(role, text);
        }
        for call in entry["calls"].as_array().into_iter().flatten() {
            app.transcript.tool_call(
                call["CallID"].as_str().unwrap_or_default(),
                call["Name"].as_str().unwrap_or("tool"),
                call["Input"].clone(),
            );
        }
    }
    app.offset = value["nextOffset"].as_u64().unwrap_or(0) as usize;
    if value["hasMore"] != true {
        for compact in value["compactions"].as_array().into_iter().flatten() {
            let id = compact["id"].as_str().unwrap_or_default();
            if !id.is_empty()
                && let Some(status) = crate::transcript::CompactStatus::from_wire(
                    compact["status"].as_str().unwrap_or_default(),
                )
            {
                app.transcript
                    .compact(id, status, compact["text"].as_str().unwrap_or_default());
            }
        }
    }
    app.approvals = value["responses"].as_array().cloned().unwrap_or_default();
    app.approval_pane
        .sync(app.approvals.first(), &app.transcript);
    for approval in &app.approvals {
        app.transcript
            .tool_approval(approval["callId"].as_str().unwrap_or_default());
    }
    app.status = value["status"].as_str().unwrap_or("idle").to_owned();
    app.running = value["status"] == "running";
    let settled =
        matches!(value["status"].as_str(), Some("idle" | "error")) && value["hasMore"] != true;
    app.activity.sync(&value["activity"], settled);
    let error = value["error"].as_str().unwrap_or_default();
    if value["errorInHistory"] == true {
        app.warn("turn", "");
    } else {
        app.warn("turn", error);
        if !error.trim().is_empty() {
            app.warnings.open = true;
        }
    }
    if settled {
        app.transcript.discard_streams();
        app.transcript.finish_tools();
    }
    app.dirty = true;
}

fn submit(app: &mut App, rpc: &Rpc, session: &str, tx: &mpsc::Sender<Update>) {
    let text = app.editor.text.trim().to_owned();
    if text.is_empty() {
        return;
    }
    let (command, argument) = text.split_once(' ').unwrap_or((&text, ""));
    match command {
        "/sessions" | "/resume" if argument.trim().is_empty() => {
            app.editor.replace("/resume ".into());
            app.menu_dismissed = false;
            return;
        }
        "/theme" | "/model" | "/effort" | "/settings" | "/mode" if argument.trim().is_empty() => {
            app.editor.replace(format!("{command} "));
            app.menu_dismissed = false;
            return;
        }
        "/settings" => {
            let argument = argument.trim();
            let Some((key, value)) = argument.split_once(' ') else {
                if let Some(setting) = commands::Setting::parse(argument) {
                    app.editor.replace(format!("/settings {} ", setting.key()));
                    app.menu_dismissed = false;
                } else {
                    app.notify("Choose a setting from /settings");
                }
                return;
            };
            let Some(setting) = commands::Setting::parse(key) else {
                app.notify("Choose a setting from /settings");
                return;
            };
            match app.configure(setting, value.trim()) {
                Ok(()) => {
                    app.warn("settings", "");
                    app.notify(format!(
                        "Setting saved · {} · {}",
                        setting.label(),
                        value.trim()
                    ));
                    app.editor = Editor::default();
                }
                Err(error) => app.warn("settings", format!("Could not save setting · {error}")),
            }
            return;
        }
        "/theme" => {
            if let Some(theme) = Theme::parse(argument.trim()) {
                match app.configure(commands::Setting::Theme, theme.name()) {
                    Ok(()) => {
                        app.warn("theme", "");
                        app.notify(format!("Theme saved · {}", theme.name()));
                    }
                    Err(error) => app.warn(
                        "theme",
                        format!("Could not save theme preference · {error}"),
                    ),
                }
                app.editor = Editor::default();
            } else {
                app.notify("Choose a theme from /theme");
            }
            return;
        }
        "/model" | "/effort" => {
            let body = if command == "/model" {
                json!({"model":argument.trim()})
            } else {
                let effort = argument.trim();
                json!({"effort":if effort=="default" {""} else {effort}})
            };
            action(rpc, session, RpcMethod::SetSessionSettings, body, tx, None);
            app.editor = Editor::default();
            app.notify("Saving model settings…");
            return;
        }
        "/mode" => {
            let mode = argument.trim();
            if ![
                "read_only",
                "ask_for_approval",
                "approve_for_me",
                "full_access",
            ]
            .contains(&mode)
            {
                app.notify("Choose a permission mode from /mode");
                return;
            }
            action(
                rpc,
                session,
                RpcMethod::SetSessionSettings,
                json!({"permissionMode":mode}),
                tx,
                None,
            );
            app.editor = Editor::default();
            app.notify("Saving permission mode…");
            return;
        }
        "/title" => {
            let title = argument.trim();
            let (method, body) = if title.is_empty() {
                (RpcMethod::GenerateSessionTitle, json!({"force":true}))
            } else {
                (RpcMethod::SetSessionTitle, json!({"title":title}))
            };
            app.title_requested = true;
            action(rpc, session, method, body, tx, Some(text.clone()));
            app.editor = Editor::default();
            app.notify(if title.is_empty() {
                "Generating session title…"
            } else {
                "Saving session title…"
            });
            return;
        }
        "/compact" => {
            if !argument.trim().is_empty() {
                app.notify("Usage · /compact");
                return;
            }
            action(
                rpc,
                session,
                RpcMethod::CompactSession,
                json!({"compactId":input_id()}),
                tx,
                None,
            );
            app.editor = Editor::default();
            return;
        }
        "/queue" => {
            let message = argument.trim();
            if message.is_empty() {
                app.notify("Usage · /queue MESSAGE");
                return;
            }
            action(
                rpc,
                session,
                RpcMethod::SendMessage,
                json!({"text":message, "inputId":input_id(), "placement":"next"}),
                tx,
                Some(text.clone()),
            );
            app.sending = true;
            app.status = "Sending…".to_owned();
            app.editor = Editor::default();
            return;
        }
        _ => {}
    }
    match text.as_str() {
        "/quit" | "/exit" => app.quit = true,
        "/cancel" => action(rpc, session, RpcMethod::CancelTurn, json!({}), tx, None),
        "/new" => action(rpc, session, RpcMethod::CreateSession, json!({}), tx, None),
        "/help" => {
            app.help_open = true;
            app.editor = Editor::default();
            app.menu_dismissed = true;
        }
        _ if text.starts_with("/resume ") => {
            action(
                rpc,
                session,
                RpcMethod::GetTranscript,
                json!({
                    "sessionId": text.trim_start_matches("/resume ").trim(), "limit": 1
                }),
                tx,
                Some(text.clone()),
            );
        }
        _ => {
            if text.starts_with('/') {
                app.notify(format!(
                    "Unknown command · {command}. Type / to browse commands."
                ));
                return;
            }
            action(
                rpc,
                session,
                RpcMethod::SendMessage,
                json!({
                    "text": text, "inputId": input_id(), "placement": "steer"
                }),
                tx,
                Some(text.clone()),
            );
            app.sending = true;
            app.status = "Sending…".to_owned();
        }
    }
    app.editor = Editor::default();
    app.history_index = app.history.len();
    app.draft = None;
}

fn display_workspace(path: &str) -> String {
    let path = std::path::Path::new(path);
    if let Some(home) = std::env::var_os("HOME")
        && let Ok(relative) = path.strip_prefix(home)
    {
        return if relative.as_os_str().is_empty() {
            "~".into()
        } else {
            format!("~/{}", relative.display())
        };
    }
    path.display().to_string()
}
