use super::App;
use crate::commands::Menu;
use ratatui::{
    Frame,
    layout::{Constraint, Layout, Margin, Rect},
    style::{Style, Stylize},
    text::{Line, Span},
    widgets::{Block, BorderType, Clear, List, ListItem, Paragraph, Wrap},
};

pub(super) fn draw(frame: &mut Frame, app: &mut App, _session: &str) {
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
    let footer_height = area.height.min(2);
    let areas = Layout::vertical([
        Constraint::Min(0),
        Constraint::Length(approval_height),
        Constraint::Length(menu_height),
        Constraint::Length(input_height.min(area.height.saturating_sub(footer_height))),
        Constraint::Length(footer_height),
    ])
    .split(area);

    let content = areas[0].inner(Margin::new(1, 1));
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
            areas[1],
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
        let inner = block.inner(areas[2]);
        frame.render_widget(block, areas[2]);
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
    let inner = block.inner(areas[3]);
    frame.render_widget(block, areas[3]);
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
    if inner.width > 0 && inner.height > 0 && !app.warnings_open {
        frame.set_cursor_position((
            inner.x + (column - x_scroll) as u16,
            inner.y + (row - y_scroll) as u16,
        ));
    }
    draw_footer(frame, app, areas[4]);
    if app.warnings_open {
        draw_warnings(frame, app, area);
    }
}

fn draw_footer(frame: &mut Frame, app: &App, area: Rect) {
    let palette = app.visible_theme().palette();
    let rows = Layout::vertical([Constraint::Length(1), Constraint::Length(1)]).split(area);
    let model = app.settings["model"]
        .as_str()
        .filter(|model| !model.is_empty())
        .unwrap_or("No model");
    let effort = app.settings["effort"].as_str().unwrap_or_default();
    let model = if effort.is_empty() {
        model.to_owned()
    } else {
        format!("{model} {effort}")
    };
    let title = if !app.title.is_empty() {
        app.title.as_str()
    } else if !app.title_preview.is_empty() {
        app.title_preview.as_str()
    } else {
        "New session"
    };
    let width = area.width as usize;
    // Share constrained space so a long path still leaves a visible title.
    let model_width = Span::raw(&model).width().min(width.saturating_sub(6) / 2);
    let remaining = width.saturating_sub(model_width + 6);
    let path_width = Span::raw(&app.workspace).width().min(remaining / 2);
    let title_width = remaining.saturating_sub(path_width);
    let metadata = Line::from(vec![
        elide(&model, model_width).fg(palette.text),
        " · ".fg(palette.muted),
        elide(&app.workspace, path_width).fg(palette.muted),
        " · ".fg(palette.muted),
        elide(title, title_width).fg(palette.muted),
    ]);
    frame.render_widget(
        Paragraph::new(metadata).style(Style::new().fg(palette.muted)),
        rows[0],
    );

    let warning = match app.warnings.len() {
        0 => String::new(),
        1 => "⚠ 1 warning · f2 to view".into(),
        count => format!("⚠ {count} warnings · f2 to view"),
    };
    let warning_width = Line::raw(&warning).width().min(area.width as usize) as u16;
    let columns =
        Layout::horizontal([Constraint::Min(0), Constraint::Length(warning_width)]).split(rows[1]);
    let left = Rect {
        width: columns[0]
            .width
            .saturating_sub(u16::from(warning_width > 0)),
        ..columns[0]
    };
    let hints = if !app.approvals.is_empty() {
        "Approval required · y allow · n reject"
    } else if app.sending {
        "Sending… · Esc cancel"
    } else if app.status == "reconnecting" {
        "Reconnecting… · CtrlQ quit"
    } else if app.running {
        "Working · Esc cancel · / commands"
    } else if !app.transcript.follow {
        "Scrollback · CtrlEnd follow · / commands"
    } else {
        "/ commands · Alt↵ newline · CtrlQ quit"
    };
    let hints = if app.notice.is_empty() {
        hints
    } else {
        app.notice.as_str()
    };
    frame.render_widget(
        Paragraph::new(elide(hints, left.width as usize)).style(Style::new().fg(palette.muted)),
        left,
    );
    frame.render_widget(
        Paragraph::new(warning)
            .right_aligned()
            .style(Style::new().fg(palette.warning)),
        columns[1],
    );
}

fn elide(text: &str, width: usize) -> String {
    let span = Span::raw(text);
    if span.width() <= width {
        return text.into();
    }
    if width == 0 {
        return String::new();
    }
    let mut shown = String::new();
    let mut used = 0;
    for grapheme in span.styled_graphemes(Style::default()) {
        let columns = Span::raw(grapheme.symbol).width();
        if used + columns > width - 1 {
            break;
        }
        shown.push_str(grapheme.symbol);
        used += columns;
    }
    shown.push('…');
    shown
}

fn draw_warnings(frame: &mut Frame, app: &mut App, area: Rect) {
    let palette = app.visible_theme().palette();
    let width = area.width.min(90);
    let height = area
        .height
        .saturating_sub(4)
        .max(3)
        .min(area.height)
        .min(20);
    let popup = Rect::new(
        area.x + area.width.saturating_sub(width) / 2,
        area.y + area.height.saturating_sub(height) / 2,
        width,
        height,
    );
    let block = Block::bordered()
        .border_type(BorderType::Rounded)
        .style(Style::new().fg(palette.text).bg(palette.panel))
        .border_style(Style::new().fg(palette.warning))
        .title(" Warnings ".fg(palette.warning).bold())
        .title_bottom(" ↑↓ scroll · F2 / Esc close ".fg(palette.muted));
    let inner = block.inner(popup);
    let mut lines = Vec::new();
    if app.warnings.is_empty() {
        lines.push(Line::raw("No active warnings").fg(palette.muted));
    }
    for (source, text) in &app.warnings {
        if !lines.is_empty() {
            lines.push(Line::default());
        }
        lines.push(Line::raw(source).fg(palette.warning).bold());
        lines.extend(text.lines().map(|line| Line::raw(line).fg(palette.text)));
    }
    let paragraph = Paragraph::new(lines).wrap(Wrap { trim: false });
    let max_scroll = paragraph
        .line_count(inner.width)
        .saturating_sub(inner.height as usize);
    app.warning_scroll = app
        .warning_scroll
        .min(max_scroll.min(u16::MAX as usize) as u16);
    frame.render_widget(Clear, popup);
    frame.render_widget(block, popup);
    frame.render_widget(paragraph.scroll((app.warning_scroll, 0)), inner);
}
