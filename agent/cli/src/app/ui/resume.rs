use crate::{
    commands::{Choice, Search},
    rpc::Rpc,
    theme::Theme,
};
use anyhow::Result;
use crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use ratatui::{
    DefaultTerminal, Frame,
    layout::{Constraint, Layout, Margin},
    style::{Style, Stylize},
    text::Line,
    widgets::{Block, List, ListItem, Paragraph},
};
use std::time::Duration;

pub async fn pick(
    terminal: &mut DefaultTerminal,
    rpc: &Rpc,
    theme: Theme,
) -> Result<Option<String>> {
    let response = rpc.list_sessions().await?;
    let sessions = response["sessions"].as_array().cloned().unwrap_or_default();
    let mut search = Search::default();
    let mut query = String::new();
    let mut selected = 0;

    loop {
        let palette = theme.palette();
        let choices = search.sessions(&sessions, &query, "");
        selected = selected.min(choices.len().saturating_sub(1));
        terminal.draw(|frame| draw(frame, &choices, &query, selected, palette))?;

        if !event::poll(Duration::from_millis(100))? {
            continue;
        }
        let Event::Key(key) = event::read()? else {
            continue;
        };
        if key.kind != KeyEventKind::Press {
            continue;
        }
        match key.code {
            KeyCode::Esc => return Ok(None),
            KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                return Ok(None);
            }
            KeyCode::Enter => {
                return Ok(choices.get(selected).map(|choice| choice.value.clone()));
            }
            KeyCode::Up => selected = selected.saturating_sub(1),
            KeyCode::Down => selected = (selected + 1).min(choices.len().saturating_sub(1)),
            KeyCode::Backspace => {
                query.pop();
                selected = 0;
            }
            KeyCode::Char(character)
                if !key
                    .modifiers
                    .intersects(KeyModifiers::CONTROL | KeyModifiers::SUPER) =>
            {
                query.push(character);
                selected = 0;
            }
            _ => {}
        }
    }
}

fn draw(
    frame: &mut Frame,
    choices: &[Choice],
    query: &str,
    selected: usize,
    palette: crate::theme::Palette,
) {
    frame.render_widget(Block::default().style(palette.base()), frame.area());
    let area = frame.area().inner(Margin::new(2, 1));
    let regions = Layout::vertical([
        Constraint::Length(1),
        Constraint::Length(1),
        Constraint::Length(1),
        Constraint::Min(0),
        Constraint::Length(1),
    ])
    .split(area);
    frame.render_widget(
        Paragraph::new("Resume session").style(Style::new().fg(palette.accent).bold()),
        regions[0],
    );
    frame.render_widget(
        Paragraph::new(format!("› {query}")).style(Style::new().fg(palette.text).bg(palette.panel)),
        regions[1],
    );
    let message = if choices.is_empty() {
        if query.is_empty() {
            "No saved sessions"
        } else {
            "No matches"
        }
    } else {
        ""
    };
    frame.render_widget(
        Paragraph::new(message).style(Style::new().fg(palette.muted)),
        regions[2],
    );
    let rows = choices
        .iter()
        .map(|choice| {
            ListItem::new(Line::from(vec![
                choice.label.clone().fg(palette.text),
                "  ".into(),
                choice.detail.clone().fg(palette.muted),
            ]))
        })
        .collect::<Vec<_>>();
    let mut state = ratatui::widgets::ListState::default().with_selected(Some(selected));
    frame.render_stateful_widget(
        List::new(rows).highlight_symbol("› ").highlight_style(
            Style::new()
                .fg(palette.selection_text)
                .bg(palette.selection)
                .bold(),
        ),
        regions[3],
        &mut state,
    );
    frame.render_widget(
        Paragraph::new("↑↓ select  Enter resume  Esc quit").style(Style::new().fg(palette.muted)),
        regions[4],
    );
}

#[cfg(test)]
mod features {
    use super::*;
    use ratatui::{Terminal, backend::TestBackend};
    use serde_json::json;

    #[test]
    fn standalone_picker_searches_session_titles_and_ids() {
        let sessions = vec![
            json!({"sessionId":"parser-123", "title":"Improve parser recovery"}),
            json!({"sessionId":"unicode-456", "title":"Fix cursor rendering"}),
        ];
        let mut search = Search::default();
        for query in ["prsr", "parser-123"] {
            let choices = search.sessions(&sessions, query, "");
            assert_eq!(choices.len(), 1);
            assert_eq!(choices[0].value, "parser-123");

            let mut terminal = Terminal::new(TestBackend::new(80, 12)).unwrap();
            terminal
                .draw(|frame| draw(frame, &choices, query, 0, Theme::default().palette()))
                .unwrap();
            let screen = terminal
                .backend()
                .buffer()
                .content
                .chunks(80)
                .map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>())
                .collect::<Vec<_>>()
                .join("\n");
            assert!(screen.contains("Resume session"));
            assert!(screen.contains("Improve parser recovery"));
            assert!(screen.contains("parser-123"));
        }
    }
}
