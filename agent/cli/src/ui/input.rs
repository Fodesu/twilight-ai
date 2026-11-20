use super::{App, Update, action, submit};
use crate::{
    commands::{self, Menu},
    rpc::Rpc,
};
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
use serde_json::json;
use tokio::sync::mpsc;

pub(super) fn handle_key(
    app: &mut App,
    key: KeyEvent,
    rpc: &Rpc,
    session: &str,
    tx: &mpsc::Sender<Update>,
) {
    let control = key.modifiers.contains(KeyModifiers::CONTROL);
    if app.warnings.handle_key(key) {
        if key.code == KeyCode::Char('q') && control {
            app.quit = true;
        }
    } else if app.selecting_session {
        if key.code == KeyCode::Esc || control && matches!(key.code, KeyCode::Char('q' | 'c')) {
            app.quit = true;
        } else if !menu_key(app, key, rpc, session, tx) {
            app.editor.handle_key(key);
        }
    } else if !app.approvals.is_empty() {
        app.approval_pane
            .sync(app.approvals.first(), &app.transcript);
        match key.code {
            KeyCode::Char('q') if control => app.quit = true,
            KeyCode::Char('c') if control => {
                action(rpc, session, "CancelTurn", json!({}), tx, None)
            }
            _ => {
                if let Some(approved) = app.approval_pane.handle_key(key) {
                    respond_to_approval(app, approved, rpc, session, tx);
                }
            }
        }
    } else if !menu_key(app, key, rpc, session, tx) {
        match key.code {
            KeyCode::Char('q') if control => app.quit = true,
            KeyCode::Char('o') if control => {
                if let Some(id) = app.tool_interaction.target().map(str::to_owned) {
                    app.transcript.toggle_tool(&id);
                }
            }
            KeyCode::Char('c') if control => {
                action(rpc, session, "CancelTurn", json!({}), tx, None)
            }
            KeyCode::Esc => action(rpc, session, "CancelTurn", json!({}), tx, None),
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
            KeyCode::PageUp => app.transcript.move_by(-20),
            KeyCode::PageDown => app.transcript.move_by(20),
            KeyCode::Up => app.transcript.move_by(-1),
            KeyCode::Down => app.transcript.move_by(1),
            KeyCode::End if control => app.transcript.tail(),
            KeyCode::Home if control => {
                app.transcript.follow = false;
                app.transcript.scroll = 0;
            }
            KeyCode::Enter
                if !key
                    .modifiers
                    .intersects(KeyModifiers::ALT | KeyModifiers::SHIFT)
                    && !app.sending =>
            {
                submit(app, rpc, session, tx)
            }
            _ => {
                app.editor.handle_key(key);
            }
        }
    }
}

pub(super) fn menu_key(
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
                Menu::Models | Menu::Effort | Menu::Themes | Menu::Sessions => {
                    let command = match menu {
                        Menu::Models => "model",
                        Menu::Effort => "effort",
                        Menu::Sessions => "resume",
                        _ => "theme",
                    };
                    if menu == Menu::Sessions && app.selecting_session && key.code == KeyCode::Tab {
                        app.editor.replace(item.value.clone());
                    } else {
                        app.editor.replace(format!("/{command} {}", item.value));
                    }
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

pub(super) fn handle_mouse(
    app: &mut App,
    event: MouseEvent,
    rpc: &Rpc,
    session: &str,
    tx: &mpsc::Sender<Update>,
) {
    let point = (event.column, event.row).into();
    app.tool_interaction.move_pointer(point);
    if app.warnings.open {
        match event.kind {
            MouseEventKind::ScrollUp => app.warnings.scroll = app.warnings.scroll.saturating_sub(3),
            MouseEventKind::ScrollDown => {
                app.warnings.scroll = app.warnings.scroll.saturating_add(3)
            }
            _ => return,
        }
        app.dirty = true;
        return;
    }
    if !app.approvals.is_empty() {
        app.approval_pane
            .sync(app.approvals.first(), &app.transcript);
        let (changed, decision) = app.approval_pane.handle_mouse(event);
        app.dirty |= changed;
        if let Some(approved) = decision {
            respond_to_approval(app, approved, rpc, session, tx);
        }
        return;
    }
    match event.kind {
        MouseEventKind::ScrollUp => {
            app.transcript.move_by(-3);
            app.dirty = true;
        }
        MouseEventKind::ScrollDown => {
            app.transcript.move_by(3);
            app.dirty = true;
        }
        MouseEventKind::Down(MouseButton::Left) => {
            if let Some(id) = app.tool_interaction.tool_at(point).map(str::to_owned) {
                app.transcript.toggle_tool(&id);
                app.dirty = true;
            }
        }
        _ => {}
    }
}

fn respond_to_approval(
    app: &mut App,
    approved: bool,
    rpc: &Rpc,
    session: &str,
    tx: &mpsc::Sender<Update>,
) {
    let Some(approval) = app.approvals.first() else {
        return;
    };
    app.approval_pane.submitted = true;
    action(
        rpc,
        session,
        "RespondToTool",
        json!({"responseId": approval["id"], "approved": approved}),
        tx,
        None,
    );
}
