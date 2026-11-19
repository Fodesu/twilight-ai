use super::{App, Update, action, submit};
use crate::{
    commands::{self, Menu},
    rpc::Rpc,
};
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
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
    } else if !menu_key(app, key, rpc, session, tx) {
        match key.code {
            KeyCode::Char('q') if control => app.quit = true,
            KeyCode::Char('o') if control => app.transcript.toggle_tools(),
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
            KeyCode::Char('y' | 'n') if !app.approvals.is_empty() && app.editor.text.is_empty() => {
                let approval = &app.approvals[0];
                action(
                    rpc,
                    session,
                    "RespondToTool",
                    json!({"responseId":approval["id"],"approved":key.code==KeyCode::Char('y')}),
                    tx,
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
