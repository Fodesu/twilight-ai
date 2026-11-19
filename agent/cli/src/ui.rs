use crate::{input_id, rpc::Rpc, transcript::Transcript};
use anyhow::{Context, Result};
use crossterm::{
    event::{self, Event, KeyCode, KeyEventKind, KeyModifiers},
    execute,
};
use ratatui::{
    DefaultTerminal, Frame,
    layout::{Constraint, Layout},
    style::{Color, Style},
    text::Line,
    widgets::{Block, Borders, Paragraph, Wrap},
};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};
use tokio::sync::mpsc;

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

struct App {
    transcript: Transcript,
    seen: HashSet<String>,
    editor: Editor,
    history: Vec<String>,
    history_index: usize,
    draft: String,
    status: String,
    approvals: Vec<Value>,
    provisional: HashMap<String, String>,
    progress_sequences: HashMap<String, (u64, u64)>,
    dirty: bool,
    offset: usize,
    sending: bool,
    quit: bool,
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
    let mut stream = watch(rpc.clone(), session.clone(), tx.clone());
    let mut app = App {
        transcript: Transcript::default(),
        seen: HashSet::new(),
        editor: Editor::default(),
        history: vec![],
        history_index: 0,
        draft: String::new(),
        status: if status["providerConfigured"] == true {
            "Connecting…".into()
        } else {
            "Set TWILIGHT_AGENT_MODEL on agentd to enable model execution".into()
        },
        approvals: vec![],
        provisional: HashMap::new(),
        progress_sequences: HashMap::new(),
        dirty: true,
        offset: 0,
        sending: false,
        quit: false,
    };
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
                        Err(error) => app.status = format!("{error} · reconnecting"),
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
                                app.provisional.clear();
                                app.history.clear();
                                app.history_index = 0;
                                app.draft.clear();
                                app.sending = false;
                                app.progress_sequences.clear();
                                stream = watch(rpc.clone(), session.clone(), tx.clone());
                            }
                            if method == "ListSessions" {
                                for item in value["sessions"].as_array().into_iter().flatten() {
                                    app.transcript.append(
                                        "session",
                                        item["sessionId"].as_str().unwrap_or_default(),
                                    );
                                }
                            }
                            app.status = value["status"].as_str().unwrap_or("accepted").to_owned();
                        }
                        Err(error) => {
                            app.status = error;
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
        if app.dirty {
            terminal.draw(|frame| draw(frame, &mut app, &session))?;
            app.dirty = false;
        }
        if !event::poll(Duration::from_millis(16))? {
            continue;
        }
        match event::read()? {
            Event::Resize(_, _) => app.dirty = true,
            Event::Paste(text) => {
                app.editor.insert(&text);
                app.dirty = true;
            }
            Event::Mouse(mouse) => {
                match mouse.kind {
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
                app.dirty = true;
            }
            _ => {}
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
        if value["ownerKind"] != "turn" {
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
                let text = app.provisional.entry(key).or_default();
                text.push_str(value["payload"].as_str().unwrap_or_default());
                if text.len() > 4096 {
                    let mut start = text.len() - 4096;
                    while !text.is_char_boundary(start) {
                        start += 1;
                    }
                    text.drain(..start);
                }
            }
            "reset" | "end" => {
                app.provisional.remove(&key);
            }
            _ => {}
        }
        return;
    }
    if value["type"] != "snapshot" {
        return;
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
            app.history.push(text.to_owned());
            app.history_index = app.history.len();
        }
        if !text.is_empty() {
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
    if let Some(error) = value["error"].as_str().filter(|error| !error.is_empty()) {
        app.status = error.to_owned();
    }
    if app.status == "idle" {
        app.provisional.clear();
    }
}

fn submit(app: &mut App, rpc: &Rpc, session: &str, tx: &mpsc::Sender<Update>) {
    let text = app.editor.text.trim().to_owned();
    if text.is_empty() {
        return;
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

fn draw(frame: &mut Frame, app: &mut App, session: &str) {
    let input_height = app.editor.text.lines().count().clamp(1, 5) as u16 + 2;
    let approval_height = if app.approvals.is_empty() { 0 } else { 6 };
    let progress_height = if app.provisional.is_empty() { 0 } else { 4 };
    let areas = Layout::vertical([
        Constraint::Min(1),
        Constraint::Length(progress_height),
        Constraint::Length(approval_height),
        Constraint::Length(input_height),
        Constraint::Length(1),
    ])
    .split(frame.area());
    let block = Block::default()
        .title(format!("Twilight · {session}"))
        .borders(Borders::ALL);
    let inner = block.inner(areas[0]);
    frame.render_widget(block, areas[0]);
    frame.render_widget(app.transcript.viewport(inner.width, inner.height), inner);
    if progress_height > 0 {
        let text = app
            .provisional
            .values()
            .next()
            .map(String::as_str)
            .unwrap_or_default();
        let start = text
            .char_indices()
            .rev()
            .nth(400)
            .map(|(i, _)| i)
            .unwrap_or(0);
        frame.render_widget(
            Paragraph::new(&text[start..])
                .wrap(Wrap { trim: false })
                .style(Style::new().fg(Color::Green)),
            areas[1],
        );
    }
    if let Some(approval) = app.approvals.first() {
        frame.render_widget(
            Paragraph::new(format!(
                "{}\n{}",
                approval["id"].as_str().unwrap_or(""),
                approval["payload"]
            ))
            .wrap(Wrap { trim: false })
            .block(Block::bordered().title("Approval · y allow · n reject")),
            areas[2],
        );
    }
    let before = &app.editor.text[..app.editor.cursor];
    let row = before.bytes().filter(|b| *b == b'\n').count();
    let column = Line::raw(before.rsplit('\n').next().unwrap_or_default()).width();
    let width = areas[3].width.saturating_sub(2).max(1) as usize;
    let x_scroll = column.saturating_sub(width.saturating_sub(1));
    let y_scroll = row.saturating_sub(input_height.saturating_sub(3) as usize);
    frame.render_widget(
        Paragraph::new(app.editor.text.as_str())
            .scroll((
                y_scroll.min(u16::MAX as usize) as u16,
                x_scroll.min(u16::MAX as usize) as u16,
            ))
            .block(Block::bordered().title("Enter send · Alt+Enter newline · /help")),
        areas[3],
    );
    if areas[3].height > 2 && areas[3].width > 2 {
        frame.set_cursor_position((
            areas[3].x + 1 + (column - x_scroll) as u16,
            areas[3].y + 1 + (row - y_scroll) as u16,
        ));
    }
    frame.render_widget(Paragraph::new(app.status.as_str()), areas[4]);
}
