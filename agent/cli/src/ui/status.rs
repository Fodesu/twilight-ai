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

pub(super) fn draw(frame: &mut Frame, content: StatusContent<'_>, palette: Palette, area: Rect) {
    let rows = Layout::vertical([Constraint::Length(1), Constraint::Length(1)]).split(area);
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
        rows[0],
    );

    let warning = match content.warning_count {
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
    frame.render_widget(
        Paragraph::new(elide(content.hint, left.width as usize))
            .style(Style::new().fg(palette.muted)),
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
