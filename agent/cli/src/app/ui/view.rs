use super::{App, layout::ScreenLayout, status};
use crate::commands::Menu;
use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    style::{Style, Stylize},
    text::Line,
    widgets::{Block, List, ListItem, Padding, Paragraph, Wrap},
};

pub(super) fn draw(frame: &mut Frame, app: &mut App) {
    let palette = app.visible_palette();
    frame.render_widget(Block::default().style(palette.base()), frame.area());
    let menu = (!app.help_open && !app.status_open)
        .then(|| app.menu())
        .flatten();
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
        app.status_open
            .then_some(12)
            .or_else(|| app.help_open.then_some(7))
            .or_else(|| menu.as_ref().map(|(_, items)| items.len())),
        approval_height,
        activity.is_some(),
        app.inbox.desired_height(frame.area().height),
        app.shells.desired_status_rows(frame.area().height),
    );
    let content = regions.transcript;
    let mut text_regions = Vec::new();
    app.item_interaction.regions.clear();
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
        let viewport = app
            .transcript
            .viewport(content.width, content.height, palette);
        app.item_interaction.regions = viewport.item_regions(content);
        if app.layout.mouse_mode == super::MouseMode::App {
            text_regions = viewport.text_regions(content);
        }
        frame.render_widget(viewport, content);
    }
    if app.layout.mouse_mode == super::MouseMode::App {
        app.selection.capture(
            frame.buffer_mut(),
            content,
            &text_regions,
            app.transcript.scroll,
        );
        app.selection.highlight(
            frame.buffer_mut(),
            Style::new()
                .fg(palette.selection_text)
                .bg(palette.selection),
        );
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
    app.inbox.draw(frame, regions.inbox, palette);
    app.shells.draw(frame, regions.shells, palette);
    if app.status_open && regions.menu.height > 0 {
        frame.render_widget(
            Block::default().style(Style::new().bg(palette.panel)),
            regions.menu,
        );
        let areas = Layout::vertical([
            Constraint::Length(1),
            Constraint::Min(0),
            Constraint::Length(1),
        ])
        .split(regions.menu);
        frame.render_widget(
            Paragraph::new("Session status").style(Style::new().fg(palette.accent).bold()),
            areas[0],
        );
        let details = app
            .status_details()
            .into_iter()
            .map(|(label, value)| {
                ListItem::new(Line::from(vec![
                    label.fg(palette.accent),
                    "  ".into(),
                    value.fg(palette.text),
                ]))
            })
            .collect::<Vec<_>>();
        frame.render_widget(List::new(details), areas[1]);
        frame.render_widget(
            Paragraph::new("Esc close").style(Style::new().fg(palette.muted)),
            areas[2],
        );
    } else if app.help_open && regions.menu.height > 0 {
        frame.render_widget(
            Block::default().style(Style::new().bg(palette.panel)),
            regions.menu,
        );
        let areas = Layout::vertical([
            Constraint::Length(1),
            Constraint::Min(0),
            Constraint::Length(1),
        ])
        .split(regions.menu);
        frame.render_widget(
            Paragraph::new("Keyboard shortcuts").style(Style::new().fg(palette.accent).bold()),
            areas[0],
        );
        frame.render_widget(
            Paragraph::new("? close").style(Style::new().fg(palette.muted)),
            areas[2],
        );
        let shortcuts = [
            ("Enter", "Send message"),
            ("Alt+Enter", "Insert a newline"),
            ("↑ / ↓", "Browse input history or choose a suggestion"),
            ("/", "Search slash commands"),
            ("Esc", "Cancel active work or close a selector"),
            ("Ctrl+O", "Expand or collapse the selected item"),
            ("Ctrl+Q", "Quit"),
        ];
        let key_width: usize = 12;
        let items = shortcuts
            .into_iter()
            .map(|(key, action)| {
                ListItem::new(Line::from(vec![
                    key.fg(palette.accent).bold(),
                    " ".repeat(key_width.saturating_sub(key.len()) + 2).into(),
                    action.fg(palette.text),
                ]))
            })
            .collect::<Vec<_>>();
        frame.render_widget(List::new(items), areas[1]);
    } else if let Some((kind, items)) = menu
        && regions.menu.height > 0
    {
        let title = match kind {
            Menu::Commands => " Commands ",
            Menu::Models => " Choose model ",
            Menu::Effort => " Reasoning effort ",
            Menu::Themes => " Theme · live preview ",
            Menu::Sessions => " Resume session ",
            Menu::Settings => " Settings ",
            Menu::PermissionModes => " Tool permissions ",
            Menu::SettingValues(setting) => setting.label(),
        };
        frame.render_widget(
            Block::default().style(Style::new().bg(palette.panel)),
            regions.menu,
        );
        let areas =
            Layout::vertical([Constraint::Length(1), Constraint::Min(0)]).split(regions.menu);
        frame.render_widget(
            Paragraph::new(title).style(Style::new().fg(palette.accent).bold()),
            areas[0],
        );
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
                areas[1],
            );
        } else {
            let label_width = items
                .iter()
                .map(|i| Line::raw(&i.label).width())
                .max()
                .unwrap_or(0)
                .min(areas[1].width as usize / 2);
            let rows = items
                .iter()
                .map(|item| {
                    let label = Line::raw(&item.label);
                    let padding = label_width.saturating_sub(label.width()) + 2;
                    ListItem::new(Line::from(vec![
                        item.label.clone().fg(if item.current {
                            palette.success
                        } else {
                            palette.text
                        }),
                        " ".repeat(padding).into(),
                        item.detail.clone().fg(palette.muted),
                    ]))
                })
                .collect::<Vec<_>>();
            let selected = app.menu_state.selected().unwrap_or(0).min(items.len() - 1);
            app.menu_state.select(Some(selected));
            frame.render_stateful_widget(
                List::new(rows).highlight_symbol("› ").highlight_style(
                    Style::new()
                        .fg(palette.selection_text)
                        .bg(palette.selection)
                        .bold(),
                ),
                areas[1],
                &mut app.menu_state,
            );
        }
    }

    let before = &app.editor.text[..app.editor.cursor];
    let row = before.bytes().filter(|b| *b == b'\n').count();
    let column = Line::raw(before.rsplit('\n').next().unwrap_or_default()).width();
    let block = Block::default()
        .style(palette.input())
        .padding(Padding::new(0, 0, 1, 1));
    let columns = Layout::horizontal([Constraint::Length(2), Constraint::Min(0)])
        .split(block.inner(regions.editor));
    let inner = columns[1];
    frame.render_widget(block, regions.editor);
    frame.render_widget(
        Paragraph::new("› ").style(Style::new().fg(palette.accent).bold()),
        columns[0],
    );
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
    let shell_label = app.shells.has_running().then(|| app.shells.compact_label());
    status::draw(
        frame,
        app.status_content(),
        palette,
        regions.status,
        shell_label.as_deref(),
        app.shells.is_focused(),
    );
    if app.warnings.open {
        app.warnings.draw(frame, palette, regions.warnings);
    }
}
