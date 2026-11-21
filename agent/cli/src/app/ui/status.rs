use crate::theme::Palette;
use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    style::{Style, Stylize},
    text::{Line, Span},
    widgets::Paragraph,
};

/// Presentation data is independent of screen coordinates and application state.
pub(super) struct StatusContent<'a> {
    pub model: &'a str,
    pub effort: &'a str,
    pub workspace: &'a str,
    pub title: &'a str,
    pub hint: &'a str,
    pub warning_count: usize,
}

pub(super) fn draw(
    frame: &mut Frame,
    content: StatusContent<'_>,
    palette: Palette,
    area: Rect,
    shell_label: Option<&str>,
    shell_focused: bool,
) {
    if area.is_empty() {
        return;
    }
    let metadata_row = Rect { height: 1, ..area };
    let footer_row = Rect {
        y: area.bottom().saturating_sub(1),
        height: 1,
        ..area
    };
    let model = if content.effort.is_empty() {
        content.model.to_owned()
    } else {
        format!("{} {}", content.model, content.effort)
    };
    let width = area.width as usize;
    // Share constrained space so a long path still leaves a visible title.
    let model_width = Span::raw(&model).width().min(width.saturating_sub(6) / 2);
    let remaining = width.saturating_sub(model_width + 6);
    let path_width = Span::raw(content.workspace).width().min(remaining / 2);
    let title_width = remaining.saturating_sub(path_width);
    let metadata = Line::from(vec![
        elide(&model, model_width).fg(palette.text),
        " · ".fg(palette.muted),
        elide(content.workspace, path_width).fg(palette.muted),
        " · ".fg(palette.muted),
        elide(content.title, title_width).fg(palette.muted),
    ]);
    frame.render_widget(
        Paragraph::new(metadata).style(Style::new().fg(palette.muted)),
        metadata_row,
    );

    let warning = match content.warning_count {
        0 => String::new(),
        1 => "⚠ 1 warning · f2 to view".into(),
        count => format!("⚠ {count} warnings · f2 to view"),
    };
    let warning_width = Line::raw(&warning).width().min(area.width as usize) as u16;
    let shell_width = if shell_label.is_some() {
        26.min(area.width.saturating_sub(warning_width).saturating_sub(4))
    } else {
        0
    };
    let available_hint_width = footer_row
        .width
        .saturating_sub(shell_width)
        .saturating_sub(warning_width);
    let separator = if shell_label.is_some() { " · " } else { "" };
    let hint_width =
        (Line::raw(content.hint).width() as u16 + 2 + Line::raw(separator).width() as u16)
            .min(available_hint_width);
    let columns = Layout::horizontal([
        Constraint::Length(hint_width),
        Constraint::Length(shell_width),
        Constraint::Length(warning_width),
    ])
    .split(footer_row);
    let left_width = columns[0].width;
    let gutter = crate::transcript::prefix_gutter(left_width);
    let left = Rect {
        x: columns[0].x + gutter,
        width: left_width.saturating_sub(gutter),
        ..columns[0]
    };
    let hint_width = left
        .width
        .saturating_sub(Line::raw(separator).width() as u16) as usize;
    let hint = elide(content.hint, hint_width).fg(palette.muted);
    let hint_line = if separator.is_empty() {
        Line::from(hint)
    } else {
        Line::from(vec![hint, separator.fg(palette.muted)])
    };
    frame.render_widget(
        Paragraph::new(hint_line).style(Style::new().fg(palette.muted)),
        left,
    );
    if let Some(label) = shell_label {
        let shell_area = columns[1];
        if shell_focused {
            frame.render_widget(
                Paragraph::new(Line::from(
                    Span::raw(elide(label, shell_area.width as usize))
                        .fg(palette.selection_text)
                        .bg(palette.selection),
                )),
                shell_area,
            );
        } else {
            frame.render_widget(
                Paragraph::new(elide(label, shell_area.width as usize))
                    .style(Style::new().fg(palette.muted)),
                shell_area,
            );
        }
    }
    frame.render_widget(
        Paragraph::new(warning)
            .right_aligned()
            .style(Style::new().fg(palette.warning)),
        columns[2],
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
