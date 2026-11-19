use crate::{
    commands::{self, Menu},
    theme::Theme,
};
use crate::{input_id, rpc::Rpc, transcript::Transcript};
use anyhow::{Context, Result};
use crossterm::{
    event::{self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers},
    execute,
};
use ratatui::{DefaultTerminal, widgets::ListState};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    time::{Duration, Instant},
};
use tokio::sync::mpsc;
#[cfg(test)]
mod features;
mod view;

const PROVIDER_WARNING: &str =
    "Configure a model with twilight-agent login --model MODEL_ID, then restart agentd";

#[derive(Default)]
struct Editor {
    text: String,
    cursor: usize,
}
impl Editor {
    fn insert(&mut self, text: &str) {
        self.text.insert_str(self.cursor, text);
        self.cursor += text.len();
    }
    fn left(&mut self) {
        if let Some((index, _)) = self.text[..self.cursor].char_indices().next_back() {
            self.cursor = index;
        }
    }
    fn right(&mut self) {
        if let Some(character) = self.text[self.cursor..].chars().next() {
            self.cursor += character.len_utf8();
        }
    }
    fn backspace(&mut self) {
        let end = self.cursor;
        self.left();
        self.text.replace_range(self.cursor..end, "");
    }
    fn delete(&mut self) {
        let start = self.cursor;
        self.right();
        self.text.replace_range(start..self.cursor, "");
        self.cursor = start;
    }
    fn replace(&mut self, text: String) {
        self.cursor = text.len();
        self.text = text;
    }
}

#[derive(Default)]
struct App {
    theme: Theme,
    settings: Value,
    models: Vec<Value>,
    models_loaded: bool,
    models_loading: bool,
    menu_state: ListState,
    menu_dismissed: bool,
    notice: String,
    notice_until: Option<Instant>,
    workspace: String,
    title: String,
    title_preview: String,
    title_revision: u64,
    title_requested: bool,
    warnings: BTreeMap<String, String>,
    warnings_open: bool,
    warning_scroll: u16,
    transcript: Transcript,
    seen: HashSet<String>,
    editor: Editor,
    history: Vec<String>,
    history_index: usize,
    draft: String,
    status: String,
    running: bool,
    approvals: Vec<Value>,
    progress_sequences: HashMap<String, (u64, u64)>,
    dirty: bool,
    offset: usize,
    sending: bool,
    quit: bool,
}
impl App {
    fn notify(&mut self, text: impl Into<String>) {
        self.notice = text.into();
        self.notice_until = Some(Instant::now() + Duration::from_secs(5));
    }
    fn warn(&mut self, source: &str, text: impl AsRef<str>) {
        let text = text.as_ref().trim();
        if text.is_empty() {
            self.warnings.remove(source);
        } else {
            self.warnings
                .insert(source.into(), text.chars().take(4096).collect());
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
        if self.menu_dismissed {
            return None;
        }
        commands::choices(&self.editor.text, &self.models, &self.settings, self.theme)
    }
    fn visible_theme(&self) -> Theme {
        if let Some((Menu::Themes, items)) = self.menu()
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
}
enum Update {
    Stream {
        session: String,
        frame: Result<Value, String>,
    },
    Action {
        session: String,
        method: String,
        result: Result<Value, String>,
        draft: Option<String>,
    },
}

fn watch(rpc: Rpc, session: String, tx: mpsc::Sender<Update>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let (frames_tx, mut frames_rx) = mpsc::channel(128);
        let follow = rpc.follow(&session, 0, &frames_tx);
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
    method: &str,
    mut body: Value,
    tx: &mpsc::Sender<Update>,
    draft: Option<String>,
) {
    if body.get("sessionId").is_none() {
        body["sessionId"] = json!(session);
    }
    let rpc = rpc.clone();
    let tx = tx.clone();
    let method = method.to_owned();
    let session = session.to_owned();
    tokio::spawn(async move {
        let result = rpc
            .call(&method, body)
            .await
            .map_err(|error| error.to_string());
        let _ = tx
            .send(Update::Action {
                session,
                method,
                result,
                draft,
            })
            .await;
    });
}

pub async fn run(terminal: &mut DefaultTerminal, rpc: Rpc, session: Option<String>) -> Result<()> {
    let status = rpc.call("GetStatus", json!({})).await?;
    let mut session = match session {
        Some(id) => id,
        None => rpc.call("CreateSession", json!({})).await?["sessionId"]
            .as_str()
            .context("server returned no sessionId")?
            .to_owned(),
    };
    let (tx, mut rx) = mpsc::channel(128);
    let mut app = App {
        theme: Theme::load(),
        workspace: display_workspace(status["workspace"].as_str().unwrap_or_default()),
        settings: rpc
            .call("GetSessionSettings", json!({"sessionId":session}))
            .await?,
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
    let mut stream = watch(rpc.clone(), session.clone(), tx.clone());
    app.transcript.tail();
    execute!(
        std::io::stdout(),
        event::EnableBracketedPaste,
        event::EnableMouseCapture
    )?;
    while !app.quit {
        for _ in 0..64 {
            let Ok(update) = rx.try_recv() else {
                break;
            };
            match update {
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
                } => {
                    if source != session {
                        continue;
                    }
                    if method == "SendMessage" {
                        app.sending = false;
                    }
                    match result {
                        Ok(value) => {
                            if method == "CreateSession" || method == "GetTranscript" {
                                stream.abort();
                                session =
                                    value["sessionId"].as_str().unwrap_or_default().to_owned();
                                app.transcript = Transcript::default();
                                app.transcript.tail();
                                app.seen.clear();
                                app.offset = 0;
                                app.approvals.clear();
                                app.history.clear();
                                app.history_index = 0;
                                app.draft.clear();
                                app.sending = false;
                                app.running = false;
                                app.progress_sequences.clear();
                                app.title.clear();
                                app.title_preview.clear();
                                app.title_revision = 0;
                                app.title_requested = false;
                                app.warnings.clear();
                                app.warnings_open = false;
                                app.warning_scroll = 0;
                                app.notice.clear();
                                app.models_loaded = false;
                                app.models_loading = false;
                                stream = watch(rpc.clone(), session.clone(), tx.clone());
                            }
                            if method == "ListModels" {
                                app.models_loading = false;
                                app.models =
                                    value["models"].as_array().cloned().unwrap_or_default();
                            }
                            app.warn(&method, value["warning"].as_str().unwrap_or_default());
                            if method == "SetSessionTitle" || method == "GenerateSessionTitle" {
                                app.update_title(&value);
                                if method == "SetSessionTitle" {
                                    app.warn("GenerateSessionTitle", "");
                                    app.notify("Session title saved");
                                } else {
                                    app.notice.clear();
                                    app.notice_until = None;
                                }
                            }
                            if method == "SetSessionSettings" {
                                app.settings = value.clone();
                                app.notify("Model settings saved · apply to the next turn");
                            }
                            if method == "ListSessions" {
                                for item in value["sessions"].as_array().into_iter().flatten() {
                                    app.transcript.append(
                                        "session",
                                        &format!(
                                            "{}  {}",
                                            item["sessionId"].as_str().unwrap_or_default(),
                                            item["title"].as_str().unwrap_or_default()
                                        ),
                                    );
                                }
                            }
                            if let Some(status) = value["status"].as_str() {
                                app.status = status.to_owned();
                            }
                        }
                        Err(error) => {
                            if method == "ListModels" {
                                app.models_loading = false;
                            }
                            app.warn(&method, error);
                            app.notice.clear();
                            app.notice_until = None;
                            if let Some(draft) = draft
                                && app.editor.text.is_empty()
                            {
                                app.editor.replace(draft);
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
            action(&rpc, &session, "GenerateSessionTitle", json!({}), &tx, None);
        }
        if app
            .notice_until
            .is_some_and(|until| Instant::now() >= until)
        {
            app.notice.clear();
            app.notice_until = None;
            app.dirty = true;
        }
        if app.dirty {
            terminal.draw(|frame| view::draw(frame, &mut app, &session))?;
            app.dirty = false;
        }
        if !event::poll(Duration::from_millis(16))? {
            continue;
        }
        let old_text = app.editor.text.clone();
        match event::read()? {
            Event::Resize(_, _) => app.dirty = true,
            Event::Paste(text) if !app.warnings_open => {
                app.editor.insert(&text);
                app.dirty = true;
            }
            Event::Mouse(mouse) => {
                match mouse.kind {
                    event::MouseEventKind::ScrollUp if app.warnings_open => {
                        app.warning_scroll = app.warning_scroll.saturating_sub(3)
                    }
                    event::MouseEventKind::ScrollDown if app.warnings_open => {
                        app.warning_scroll = app.warning_scroll.saturating_add(3)
                    }
                    event::MouseEventKind::ScrollUp => app.transcript.move_by(-3),
                    event::MouseEventKind::ScrollDown => app.transcript.move_by(3),
                    _ => {}
                }
                app.dirty = true;
            }
            Event::Key(key)
                if key.kind == KeyEventKind::Press || key.kind == KeyEventKind::Repeat =>
            {
                let control = key.modifiers.contains(KeyModifiers::CONTROL);
                let alt = key.modifiers.contains(KeyModifiers::ALT);
                if !warning_key(&mut app, key) && !menu_key(&mut app, key, &rpc, &session, &tx) {
                    match key.code {
                        KeyCode::Char('q') if control => app.quit = true,
                        KeyCode::Char('c') if control => {
                            action(&rpc, &session, "CancelTurn", json!({}), &tx, None)
                        }
                        KeyCode::Esc => action(&rpc, &session, "CancelTurn", json!({}), &tx, None),
                        KeyCode::Char('p') if control => {
                            if app.history_index == app.history.len() {
                                app.draft = app.editor.text.clone();
                            }
                            app.history_index = app.history_index.saturating_sub(1);
                            if let Some(text) = app.history.get(app.history_index) {
                                app.editor.replace(text.clone());
                            }
                        }
                        KeyCode::Char('n') if control => {
                            app.history_index = (app.history_index + 1).min(app.history.len());
                            app.editor.replace(
                                app.history
                                    .get(app.history_index)
                                    .cloned()
                                    .unwrap_or_else(|| app.draft.clone()),
                            );
                        }
                        KeyCode::Char('y' | 'n')
                            if !app.approvals.is_empty() && app.editor.text.is_empty() =>
                        {
                            let approval = &app.approvals[0];
                            action(
                                &rpc,
                                &session,
                                "RespondToTool",
                                json!({"responseId":approval["id"],"approved":key.code==KeyCode::Char('y')}),
                                &tx,
                                None,
                            );
                        }
                        KeyCode::PageUp => app.transcript.move_by(-20),
                        KeyCode::PageDown => app.transcript.move_by(20),
                        KeyCode::Up => app.transcript.move_by(-1),
                        KeyCode::Down => app.transcript.move_by(1),
                        KeyCode::End if control => app.transcript.tail(),
                        KeyCode::Home if control => {
                            app.transcript.follow = false;
                            app.transcript.scroll = 0;
                        }
                        KeyCode::Left => app.editor.left(),
                        KeyCode::Right => app.editor.right(),
                        KeyCode::Home => {
                            app.editor.cursor = app.editor.text[..app.editor.cursor]
                                .rfind('\n')
                                .map(|i| i + 1)
                                .unwrap_or(0)
                        }
                        KeyCode::End => {
                            app.editor.cursor = app.editor.text[app.editor.cursor..]
                                .find('\n')
                                .map(|i| app.editor.cursor + i)
                                .unwrap_or(app.editor.text.len())
                        }
                        KeyCode::Backspace => app.editor.backspace(),
                        KeyCode::Delete => app.editor.delete(),
                        KeyCode::Enter if alt || key.modifiers.contains(KeyModifiers::SHIFT) => {
                            app.editor.insert("\n")
                        }
                        KeyCode::Enter if !app.sending => submit(&mut app, &rpc, &session, &tx),
                        KeyCode::Char(character) if !control && !alt => {
                            app.editor.insert(&character.to_string())
                        }
                        _ => {}
                    }
                }
                app.dirty = true;
            }
            _ => {}
        }
        if app.editor.text != old_text {
            app.menu_state = ListState::default().with_selected(Some(0));
            app.menu_dismissed = false;
        }
        if app.editor.text.starts_with("/model") && !app.models_loaded {
            app.models_loaded = true;
            app.models_loading = true;
            action(&rpc, &session, "ListModels", json!({}), &tx, None);
        }
    }
    stream.abort();
    execute!(
        std::io::stdout(),
        event::DisableBracketedPaste,
        event::DisableMouseCapture
    )?;
    Ok(())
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
                app.transcript.stream_delta(
                    step,
                    &format!("{key}/{}", stamp.0),
                    value["payload"].as_str().unwrap_or_default(),
                );
            }
            "reset" => {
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
            "summary" => "summary",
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
            app.history.push(text.to_owned());
            app.history_index = app.history.len();
        }
        if kind == "assistant" {
            app.transcript.commit_stream(id, text);
        } else if !text.is_empty() {
            app.transcript.append(role, text);
        }
        for call in entry["calls"].as_array().into_iter().flatten() {
            app.transcript.append(
                "tool call",
                &format!(
                    "{} {}",
                    call["Name"].as_str().unwrap_or("tool"),
                    call["Input"]
                ),
            );
        }
    }
    app.offset = value["nextOffset"].as_u64().unwrap_or(0) as usize;
    app.approvals = value["responses"].as_array().cloned().unwrap_or_default();
    for approval in &app.approvals {
        let id = approval["id"].as_str().unwrap_or_default();
        if app.seen.insert(format!("approval/{id}")) {
            app.transcript.append(
                "approval",
                &serde_json::to_string_pretty(approval).unwrap_or_default(),
            );
        }
    }
    app.status = value["status"].as_str().unwrap_or("idle").to_owned();
    app.running = value["status"] == "running";
    app.warn("turn", value["error"].as_str().unwrap_or_default());
    if value["status"] == "idle" && value["hasMore"] != true {
        app.transcript.discard_streams();
    }
}

fn submit(app: &mut App, rpc: &Rpc, session: &str, tx: &mpsc::Sender<Update>) {
    let text = app.editor.text.trim().to_owned();
    if text.is_empty() {
        return;
    }
    let (command, argument) = text.split_once(' ').unwrap_or((&text, ""));
    match command {
        "/theme" | "/model" | "/effort" if argument.trim().is_empty() => {
            app.editor.replace(format!("{command} "));
            app.menu_dismissed = false;
            return;
        }
        "/theme" => {
            if let Some(theme) = Theme::parse(argument.trim()) {
                app.theme = theme;
                match theme.save() {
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
            action(
                rpc,
                session,
                "SetSessionSettings",
                body,
                tx,
                Some(text.clone()),
            );
            app.editor = Editor::default();
            app.notify("Saving model settings…");
            return;
        }
        "/title" => {
            let title = argument.trim();
            let (method, body) = if title.is_empty() {
                ("GenerateSessionTitle", json!({"force":true}))
            } else {
                ("SetSessionTitle", json!({"title":title}))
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
        _ => {}
    }
    match text.as_str() {
        "/quit" | "/exit" => app.quit = true,
        "/cancel" => action(rpc, session, "CancelTurn", json!({}), tx, None),
        "/new" => action(rpc, session, "CreateSession", json!({}), tx, None),
        "/sessions" => action(
            rpc,
            session,
            "ListSessions",
            json!({"limit": 200}),
            tx,
            None,
        ),
        "/help" => app.transcript.append(
            "help",
            concat!(
                "Enter send · Alt+Enter newline · Ctrl+P/N input history\n",
                "PgUp/PgDn or mouse wheel scroll · Ctrl+End follow\n",
                "Esc/Ctrl+C cancel turn · Ctrl+Q quit · y/n approve/reject\n",
                "Approval details are available in scrollback.\n",
                "/new · /sessions · /resume SESSION_ID · /cancel · /help · /quit\n",
                "/model · /effort · /theme open searchable selectors\n",
                "/title generates a title · /title TEXT renames the session\n",
                "F2 view warnings · Esc close warnings\n",
                "↑↓ navigate suggestions · Tab complete · Enter select · Esc dismiss\n",
                "Prefix a message with /steer to deliver it to the active turn."
            ),
        ),
        _ if text.starts_with("/resume ") => {
            action(
                rpc,
                session,
                "GetTranscript",
                json!({
                    "sessionId": text.trim_start_matches("/resume ").trim(), "limit": 1
                }),
                tx,
                None,
            );
        }
        _ => {
            if text.starts_with('/') && !text.starts_with("/steer ") {
                app.notify(format!(
                    "Unknown command · {command}. Type / to browse commands."
                ));
                return;
            }
            let (placement, message) = match text.strip_prefix("/steer ") {
                Some(message) => ("steer", message),
                None => ("next", text.as_str()),
            };
            action(
                rpc,
                session,
                "SendMessage",
                json!({
                    "text": message, "inputId": input_id(), "placement": placement
                }),
                tx,
                Some(text.clone()),
            );
            app.sending = true;
            app.status = "Sending…".to_owned();
        }
    }
    app.editor = Editor::default();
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

fn warning_key(app: &mut App, key: KeyEvent) -> bool {
    if key.code == KeyCode::F(2) {
        app.warnings_open = !app.warnings_open && !app.warnings.is_empty();
        app.warning_scroll = 0;
        return true;
    }
    if !app.warnings_open {
        return false;
    }
    match key.code {
        KeyCode::Esc => app.warnings_open = false,
        KeyCode::Up => app.warning_scroll = app.warning_scroll.saturating_sub(1),
        KeyCode::Down => app.warning_scroll = app.warning_scroll.saturating_add(1),
        KeyCode::PageUp => app.warning_scroll = app.warning_scroll.saturating_sub(10),
        KeyCode::PageDown => app.warning_scroll = app.warning_scroll.saturating_add(10),
        KeyCode::Home => app.warning_scroll = 0,
        KeyCode::End => app.warning_scroll = u16::MAX,
        KeyCode::Char('q') if key.modifiers.contains(KeyModifiers::CONTROL) => app.quit = true,
        _ => {}
    }
    true
}

fn menu_key(
    app: &mut App,
    key: KeyEvent,
    rpc: &Rpc,
    session: &str,
    tx: &mpsc::Sender<Update>,
) -> bool {
    if key
        .modifiers
        .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT | KeyModifiers::SHIFT)
    {
        return false;
    }
    let Some((menu, items)) = app.menu() else {
        return false;
    };
    let selected = app
        .menu_state
        .selected()
        .unwrap_or(0)
        .min(items.len().saturating_sub(1));
    match key.code {
        KeyCode::Esc => app.menu_dismissed = true,
        KeyCode::Up => app.menu_state.select(Some(selected.saturating_sub(1))),
        KeyCode::Down => app
            .menu_state
            .select(Some((selected + 1).min(items.len().saturating_sub(1)))),
        KeyCode::Tab | KeyCode::Enter => {
            let Some(item) = items.get(selected) else {
                return key.code != KeyCode::Enter;
            };
            match menu {
                Menu::Commands => {
                    let Some(command) = commands::COMMANDS.iter().find(|c| c.name == item.value)
                    else {
                        return true;
                    };
                    if command.arguments {
                        app.editor.replace(format!("/{} ", command.name));
                    } else {
                        app.editor.replace(format!("/{}", command.name));
                        if key.code == KeyCode::Enter {
                            submit(app, rpc, session, tx);
                        }
                    }
                }
                Menu::Models | Menu::Effort | Menu::Themes => {
                    let command = match menu {
                        Menu::Models => "model",
                        Menu::Effort => "effort",
                        _ => "theme",
                    };
                    app.editor.replace(format!("/{command} {}", item.value));
                    if key.code == KeyCode::Enter {
                        submit(app, rpc, session, tx);
                    }
                }
            }
        }
        _ => return false,
    }
    true
}
