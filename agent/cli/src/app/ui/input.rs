use super::{App, Update, action, submit};
use crate::{
    commands::{self, Menu},
    rpc::{Rpc, RpcMethod},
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
    if app.help_open {
        if key.code == KeyCode::Esc || key.code == KeyCode::Char('?') {
            app.help_open = false;
            app.dirty = true;
        }
        return;
    }
    if key.code == KeyCode::Char('?')
        && app.editor.text.is_empty()
        && !app.warnings.open
        && app.approvals.is_empty()
    {
        app.help_open = true;
        app.dirty = true;
        return;
    }
    let control = key.modifiers.contains(KeyModifiers::CONTROL);
    let copy = matches!(key.code, KeyCode::Char('c' | 'C'))
        && key
            .modifiers
            .intersects(KeyModifiers::CONTROL | KeyModifiers::SUPER);
    if copy && app.selection.has_text() && !app.warnings.open && app.approvals.is_empty() {
        app.pending_copy = app.selection.text();
        return;
    }
    if key.code == KeyCode::Esc
        && app.selection.has_text()
        && !app.warnings.open
        && app.approvals.is_empty()
    {
        app.selection.clear();
        return;
    }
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
                action(rpc, session, RpcMethod::CancelTurn, json!({}), tx, None)
            }
            _ => {
                if let Some(approved) = app.approval_pane.handle_key(key) {
                    respond_to_approval(app, approved, rpc, session, tx);
                }
            }
        }
    } else if !menu_key(app, key, rpc, session, tx) {
        if key.code == KeyCode::Esc && app.shells.return_to_composer() {
            app.dirty = true;
            return;
        }
        if key.code == KeyCode::Esc && app.shells.close() {
            app.dirty = true;
            return;
        }
        match key.code {
            KeyCode::Char('q') if control => app.quit = true,
            KeyCode::Char('o') if control => {
                if let Some(id) = app.item_interaction.target().cloned() {
                    app.transcript.toggle_item(&id);
                }
            }
            KeyCode::Char('c') if control => {
                action(rpc, session, RpcMethod::CancelTurn, json!({}), tx, None)
            }
            KeyCode::Esc => action(rpc, session, RpcMethod::CancelTurn, json!({}), tx, None),
            KeyCode::PageUp => app.transcript.move_by(-20),
            KeyCode::PageDown => app.transcript.move_by(20),
            KeyCode::Up if key.modifiers.is_empty() => {
                if app.shells.is_open() && app.editor.text.is_empty() {
                    app.shells.move_selection(false);
                    app.dirty = true;
                } else if app.shells.return_to_composer() {
                    app.dirty = true;
                } else if !app.editor.up() {
                    browse_history(app, true);
                }
            }
            KeyCode::Down if key.modifiers.is_empty() => {
                if app.shells.is_open() && app.editor.text.is_empty() {
                    app.shells.move_selection(true);
                    app.dirty = true;
                } else if app.editor.text.is_empty() && app.shells.focus_from_composer() {
                    app.dirty = true;
                } else if !app.editor.down() {
                    browse_history(app, false);
                }
            }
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
                if app.editor.text.is_empty() && app.shells.open_or_toggle_details() {
                    app.dirty = true;
                } else {
                    submit(app, rpc, session, tx)
                }
            }
            _ => {
                app.editor.handle_key(key);
            }
        }
    }
}

fn browse_history(app: &mut App, previous: bool) {
    let index = if previous {
        app.history_index.saturating_sub(1)
    } else {
        (app.history_index + 1).min(app.history.len())
    };
    if index == app.history_index {
        return;
    }
    if app.history_index == app.history.len() {
        app.draft = Some(app.editor.clone());
    }
    app.history_index = index;
    if let Some(text) = app.history.get(index) {
        app.editor.replace(text.clone());
    } else {
        app.editor = app.draft.take().unwrap_or_default();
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
                Menu::Settings => {
                    app.editor.replace(format!("/settings {} ", item.value));
                    app.menu_state.select(Some(0));
                }
                Menu::SettingValues(setting) => {
                    app.editor
                        .replace(format!("/settings {} {}", setting.key(), item.value));
                    if key.code == KeyCode::Enter {
                        submit(app, rpc, session, tx);
                    }
                }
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
                Menu::Models
                | Menu::Effort
                | Menu::Themes
                | Menu::Sessions
                | Menu::PermissionModes => {
                    let command = match menu {
                        Menu::Models => "model",
                        Menu::Effort => "effort",
                        Menu::Sessions => "resume",
                        Menu::PermissionModes => "mode",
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
    if app.layout.mouse_mode == super::MouseMode::Native {
        return;
    }
    let point = (event.column, event.row).into();
    app.item_interaction.move_pointer(point);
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
        MouseEventKind::Down(MouseButton::Left) if app.shells.handle_click(point) => {
            app.dirty = true;
        }
        MouseEventKind::ScrollUp => {
            app.transcript.move_by(-3);
            app.dirty = true;
        }
        MouseEventKind::ScrollDown => {
            app.transcript.move_by(3);
            app.dirty = true;
        }
        MouseEventKind::Down(MouseButton::Left) => {
            app.pressed_item = app.item_interaction.item_at(point).cloned();
            app.selection.begin(point);
            app.dirty = true;
        }
        MouseEventKind::Drag(MouseButton::Left) => {
            let scroll = app.selection.drag(point);
            if scroll != 0 {
                app.transcript.move_by(scroll);
            }
            app.dirty = true;
        }
        MouseEventKind::Up(MouseButton::Left) => {
            app.selection.release(point);
            if app.selection.has_text() {
                if app.layout.copy_on_select {
                    app.pending_copy = app.selection.text();
                }
            } else if let Some(id) = app.pressed_item.take()
                && app.item_interaction.item_at(point) == Some(&id)
            {
                app.transcript.toggle_item(&id);
            }
            app.pressed_item = None;
            app.dirty = true;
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
        RpcMethod::RespondToTool,
        json!({"responseId": approval["id"], "approved": approved}),
        tx,
        None,
    );
}
