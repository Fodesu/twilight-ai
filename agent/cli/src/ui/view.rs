use super::{App, layout::ScreenLayout, status};
use crate::commands::Menu;
use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    style::{Style, Stylize},
    text::Line,
    widgets::{Block, BorderType, List, ListItem, Padding, Paragraph, Wrap},
};

pub(super) fn draw(frame: &mut Frame, app: &mut App) {
    let palette = app.visible_theme().palette();
    frame.render_widget(Block::default().style(palette.base()), frame.area());
    let menu = app.menu();
    let activity = app
        .activity
        .content(!app.approvals.is_empty(), app.status == "reconnecting");
    app.approval_pane
        .sync(app.approvals.first(), &app.transcript);
    let approval_height = if app.approvals.is_empty() {
        0
    } else {
        app.approval_pane.desired_height(frame.area())
    };
    let regions = ScreenLayout::new(
        frame.area(),
        app.layout,
        app.editor.text.split('\n').count(),
        menu.as_ref().map(|(_, items)| items.len()),
        approval_height,
        activity.is_some(),
    );
    let content = regions.transcript;
    app.tool_interaction.regions.clear();
    if app.transcript.is_empty() && content.height > 4 && !app.selecting_session {
        let welcome = Rect::new(
            content.x + 1,
            content.y + content.height / 3,
            content.width.saturating_sub(2),
            4,
        );
        frame.render_widget(
            Paragraph::new(vec![
                Line::from("What are we building?").fg(palette.text).bold(),
                Line::default(),
                Line::from("Describe a task, paste context, or type / for commands.")
                    .fg(palette.muted),
            ])
            .wrap(Wrap { trim: false }),
            welcome,
        );
    } else {
        let viewport = app
            .transcript
            .viewport(content.width, content.height, palette);
        app.tool_interaction.regions = viewport.tool_regions(content);
        frame.render_widget(viewport, content);
    }
    if let Some(activity) = activity {
        frame.render_widget(
            Paragraph::new(activity).style(Style::new().fg(palette.muted)),
            regions.activity,
        );
    }
    if !app.approvals.is_empty() {
        app.approval_pane
            .draw(frame, regions.approval, palette, app.approvals.len());
    }
    if let Some((kind, items)) = menu
        && regions.menu.height > 0
    {
        let title = match kind {
            Menu::Commands => " Commands ",
            Menu::Models => " Choose model ",
            Menu::Effort => " Reasoning effort ",
            Menu::Themes => " Theme · live preview ",
            Menu::Sessions => " Resume session ",
        };
        let hint = " ↑↓ navigate · Enter select · Tab complete · Esc close ";
        let block = Block::bordered()
            .border_type(BorderType::Rounded)
            .style(Style::new().bg(palette.panel))
            .border_style(Style::new().fg(palette.border))
            .title(title.fg(palette.accent).bold())
            .title_bottom(hint.fg(palette.muted));
        let inner = block.inner(regions.menu);
        frame.render_widget(block, regions.menu);
        if items.is_empty() {
            let message = if app.models_loading && kind == Menu::Models {
                "Loading provider models…"
            } else if kind == Menu::Sessions && app.sessions_loading {
                "Loading saved sessions…"
            } else if kind == Menu::Sessions && app.sessions_error {
                "Could not load sessions. F2 for details. Reopen /resume to retry."
            } else if kind == Menu::Sessions && app.sessions.is_empty() {
                "No saved sessions yet."
            } else {
                "No matches. Edit the query to see more choices."
            };
            frame.render_widget(
                Paragraph::new(message).style(Style::new().fg(palette.muted)),
                inner,
            );
        } else {
            let label_width = items
                .iter()
                .map(|i| Line::raw(&i.label).width())
                .max()
                .unwrap_or(0)
                .min(inner.width as usize / 2);
            let rows = items
                .iter()
                .map(|item| {
                    let label = Line::raw(&item.label);
                    let padding = label_width.saturating_sub(label.width()) + 2;
                    ListItem::new(Line::from(vec![
                        if item.current {
                            "● ".fg(palette.success)
                        } else {
                            "  ".into()
                        },
                        item.label.clone().fg(palette.text),
                        " ".repeat(padding).into(),
                        item.detail.clone().fg(palette.muted),
                    ]))
                })
                .collect::<Vec<_>>();
            let selected = app.menu_state.selected().unwrap_or(0).min(items.len() - 1);
            app.menu_state.select(Some(selected));
            frame.render_stateful_widget(
                List::new(rows)
                    .highlight_symbol("› ")
                    .highlight_style(Style::new().bg(palette.selection).bold()),
                inner,
                &mut app.menu_state,
            );
        }
    }

    let before = &app.editor.text[..app.editor.cursor];
    let row = before.bytes().filter(|b| *b == b'\n').count();
    let column = Line::raw(before.rsplit('\n').next().unwrap_or_default()).width();
    let block = Block::default()
        .style(palette.input())
        .padding(Padding::new(1, 1, 1, 1));
    let columns = Layout::horizontal([Constraint::Length(2), Constraint::Min(0)])
        .split(block.inner(regions.editor));
    let inner = columns[1];
    frame.render_widget(block, regions.editor);
    frame.render_widget(
        Paragraph::new("❯ ").style(Style::new().fg(palette.accent).bold()),
        columns[0],
    );
    let x_scroll = column.saturating_sub(inner.width.saturating_sub(1) as usize);
    let y_scroll = row.saturating_sub(inner.height.saturating_sub(1) as usize);
    let (text, style) = if app.editor.text.is_empty() {
        (
            if app.selecting_session {
                "Search sessions by title or ID"
            } else {
                "Ask anything, or / for commands"
            },
            Style::new().fg(palette.muted),
        )
    } else {
        (app.editor.text.as_str(), Style::new().fg(palette.text))
    };
    frame.render_widget(
        Paragraph::new(text).style(style).scroll((
            y_scroll.min(u16::MAX as usize) as u16,
            x_scroll.min(u16::MAX as usize) as u16,
        )),
        inner,
    );
    if inner.width > 0
        && inner.height > 0
        && !app.warnings.open
        && app.approvals.is_empty()
        && app.cursor_blink.visible
    {
        frame.set_cursor_position((
            inner.x + (column - x_scroll) as u16,
            inner.y + (row - y_scroll) as u16,
        ));
    }
    status::draw(frame, app.status_content(), palette, regions.status);
    if app.warnings.open {
        app.warnings.draw(frame, palette, regions.warnings);
    }
}
