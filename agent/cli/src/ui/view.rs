use super::App;
use crate::commands::Menu;
use ratatui::{
    Frame,
    layout::{Constraint, Layout, Margin, Rect},
    style::{Style, Stylize},
    text::{Line, Span},
    widgets::{Block, BorderType, Borders, List, ListItem, Paragraph, Wrap},
};

pub(super) fn draw(frame: &mut Frame, app: &mut App, session: &str) {
    let palette = app.visible_theme().palette();
    frame.render_widget(Block::default().style(palette.base()), frame.area());
    let area = frame
        .area()
        .inner(Margin::new(u16::from(frame.area().width > 50), 0));
    let menu = app.menu();
    let menu_height = menu
        .as_ref()
        .map(|(_, items)| (items.len().clamp(1, 7) + 3) as u16)
        .unwrap_or(0)
        .min(area.height.saturating_sub(8));
    let input_height =
        (app.editor.text.split('\n').count().clamp(1, 5) as u16 + 2).min(area.height);
    let approval_height = if app.approvals.is_empty() { 0 } else { 5 };
    let progress_height = if app.provisional.is_empty() { 0 } else { 4 };
    let areas = Layout::vertical([
        Constraint::Length(if area.height > 12 { 3 } else { 1 }),
        Constraint::Min(0),
        Constraint::Length(progress_height),
        Constraint::Length(approval_height),
        Constraint::Length(menu_height),
        Constraint::Length(input_height),
        Constraint::Length(u16::from(!app.notice.is_empty())),
        Constraint::Length(1),
    ])
    .split(area);

    let heading = Layout::horizontal([
        Constraint::Min(0),
        Constraint::Length(if area.width >= 60 { 18 } else { 0 }),
    ])
    .split(areas[0]);
    let model = app.settings["model"]
        .as_str()
        .filter(|v| !v.is_empty())
        .unwrap_or("Configure a provider on agentd");
    let effort = app.settings["effort"]
        .as_str()
        .filter(|v| !v.is_empty())
        .unwrap_or("default");
    let title = vec![
        Line::from(vec![
            " twilight ".fg(palette.accent).bold(),
            " / local agent".fg(palette.muted),
        ]),
        Line::from(vec![
            Span::raw(" "),
            model.fg(palette.text),
            format!("  ·  {effort}").fg(palette.muted),
        ]),
    ];
    frame.render_widget(Paragraph::new(title), heading[0]);
    frame.render_widget(
        Paragraph::new(format!(
            "session {}",
            session.chars().take(8).collect::<String>()
        ))
        .right_aligned()
        .style(Style::new().fg(palette.muted)),
        heading[1],
    );
    if areas[0].height > 2 {
        frame.render_widget(
            Block::default()
                .borders(Borders::BOTTOM)
                .border_style(Style::new().fg(palette.border)),
            areas[0],
        );
    }

    let content = areas[1].inner(Margin::new(1, 1));
    if app.transcript.is_empty() && content.height > 4 {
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
        frame.render_widget(
            app.transcript
                .viewport(content.width, content.height, palette),
            content,
        );
    }
    if let Some(text) = app.provisional.values().next() {
        let start = text
            .char_indices()
            .rev()
            .nth(400)
            .map(|(i, _)| i)
            .unwrap_or(0);
        frame.render_widget(
            Paragraph::new(&text[start..])
                .wrap(Wrap { trim: false })
                .style(Style::new().fg(palette.text))
                .block(
                    Block::default()
                        .borders(Borders::LEFT)
                        .border_style(Style::new().fg(palette.success))
                        .title(" agent · streaming ".fg(palette.success)),
                ),
            areas[2],
        );
    }
    if let Some(approval) = app.approvals.first() {
        frame.render_widget(
            Paragraph::new(approval["payload"].to_string())
                .wrap(Wrap { trim: false })
                .style(Style::new().fg(palette.text).bg(palette.panel))
                .block(
                    Block::bordered()
                        .border_type(BorderType::Rounded)
                        .border_style(Style::new().fg(palette.warning))
                        .title(" Approval required ".fg(palette.warning).bold())
                        .title_bottom(" y allow · n reject · empty input ".fg(palette.muted)),
                ),
            areas[3],
        );
    }
    if let Some((kind, items)) = menu
        && menu_height > 0
    {
        let title = match kind {
            Menu::Commands => " Commands ",
            Menu::Models => " Choose model ",
            Menu::Effort => " Reasoning effort ",
            Menu::Themes => " Theme · live preview ",
        };
        let hint = " ↑↓ navigate · Enter select · Tab complete · Esc close ";
        let block = Block::bordered()
            .border_type(BorderType::Rounded)
            .style(Style::new().bg(palette.panel))
            .border_style(Style::new().fg(palette.border))
            .title(title.fg(palette.accent).bold())
            .title_bottom(hint.fg(palette.muted));
        let inner = block.inner(areas[4]);
        frame.render_widget(block, areas[4]);
        if items.is_empty() {
            let message = if app.models_loading && kind == Menu::Models {
                "Loading provider models…"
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
    let block = Block::bordered()
        .border_type(BorderType::Rounded)
        .border_style(Style::new().fg(palette.accent))
        .style(Style::new().bg(palette.panel))
        .title(" › ".fg(palette.accent).bold());
    let inner = block.inner(areas[5]);
    frame.render_widget(block, areas[5]);
    let x_scroll = column.saturating_sub(inner.width.saturating_sub(1) as usize);
    let y_scroll = row.saturating_sub(inner.height.saturating_sub(1) as usize);
    let (text, style) = if app.editor.text.is_empty() {
        (
            "Ask anything, or / for commands",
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
    if inner.width > 0 && inner.height > 0 {
        frame.set_cursor_position((
            inner.x + (column - x_scroll) as u16,
            inner.y + (row - y_scroll) as u16,
        ));
    }
    frame.render_widget(
        Paragraph::new(app.notice.as_str()).style(Style::new().fg(palette.warning)),
        areas[6],
    );
    let footer = Layout::horizontal([
        Constraint::Min(0),
        Constraint::Length(if area.width > 75 { 53 } else { 0 }),
    ])
    .split(areas[7]);
    let state = if app.sending {
        "sending"
    } else {
        app.status.as_str()
    };
    let color = if !app.approvals.is_empty() {
        palette.warning
    } else {
        palette.success
    };
    frame.render_widget(
        Paragraph::new(Line::from(vec![
            " ● ".fg(color),
            state.fg(palette.muted),
            if app.transcript.follow {
                Span::raw("")
            } else {
                " · scrollback".fg(palette.accent)
            },
        ])),
        footer[0],
    );
    frame.render_widget(
        Paragraph::new("/ commands  ·  Alt↵ newline  ·  Esc cancel  ·  CtrlQ quit")
            .right_aligned()
            .style(Style::new().fg(palette.muted)),
        footer[1],
    );
}
