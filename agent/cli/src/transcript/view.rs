use super::{Entry, EntryKind};
use crate::theme::Palette;
use ratatui::{
    buffer::Buffer,
    layout::Rect,
    style::{Style, Stylize},
    text::{Line, Text},
    widgets::{Block, Borders, Paragraph, Widget, Wrap},
};

struct VisibleEntry {
    panel: Rect,
    body: Rect,
    input: bool,
    paragraph: Paragraph<'static>,
    tool: Option<ToolRegion>,
}

#[derive(Clone)]
pub struct ToolRegion {
    pub id: String,
    pub body: Rect,
    pub control: Option<Rect>,
}

pub struct Viewport {
    entries: Vec<VisibleEntry>,
    palette: Palette,
    hovered: Option<String>,
}

impl Viewport {
    pub(super) fn new(
        entries: &[Entry],
        mut before: usize,
        scroll: usize,
        width: u16,
        height: u16,
        palette: Palette,
    ) -> Self {
        let end_row = scroll.saturating_add(height as usize);
        let mut visible = Vec::new();
        for entry in entries {
            let body_rows = entry.ends.last().copied().unwrap_or(0);
            if entry.lines.is_empty() {
                continue;
            }
            let padding = entry.kind.padding();
            let panel_end = before + body_rows + padding * 2;
            let panel_start = before.max(scroll);
            let body_start = (before + padding).max(scroll);
            let body_end = (before + padding + body_rows).min(end_row);
            let local_scroll = body_start.saturating_sub(before + padding);
            let start_line = entry.ends.partition_point(|end| *end <= local_scroll);
            let mut first_row = body_start;
            let mut lines = Vec::new();
            for (index, text) in entry.lines.iter().enumerate().skip(start_line) {
                let row =
                    before + padding + index.checked_sub(1).map(|i| entry.ends[i]).unwrap_or(0);
                if row >= body_end {
                    break;
                }
                if lines.is_empty() {
                    first_row = row;
                }
                let mut line = text.clone();
                if index == 0 && matches!(entry.kind, EntryKind::Detail) {
                    line = line.fg(palette.role(&text.to_string())).bold();
                }
                if matches!(entry.kind, EntryKind::Assistant) {
                    resolve_markdown_style(&mut line, palette);
                }
                if let EntryKind::Tool { failed, compact } = entry.kind {
                    let text = text.to_string();
                    let color = if index == 0 {
                        if failed {
                            palette.warning
                        } else {
                            palette.accent
                        }
                    } else if text.starts_with("    + ") {
                        palette.success
                    } else if text.starts_with("    - ") {
                        palette.warning
                    } else {
                        palette.muted
                    };
                    if compact || entry.disclosure_line == Some(index) {
                        let mut clipped = String::new();
                        let mut used = 0;
                        let span = ratatui::text::Span::raw(&text);
                        for grapheme in span.styled_graphemes(Style::default()) {
                            let columns = ratatui::text::Span::raw(grapheme.symbol).width();
                            if used + columns > width.saturating_sub(1) as usize {
                                break;
                            }
                            clipped.push_str(grapheme.symbol);
                            used += columns;
                        }
                        if Line::raw(&text).width() > width as usize {
                            clipped.push('…');
                            line = Line::raw(clipped);
                        }
                    }
                    line = line.fg(color);
                    if index == 0 {
                        line = line.bold();
                    }
                }
                lines.push(line);
            }
            let input = matches!(entry.kind, EntryKind::Input);
            let style = if input {
                palette.input()
            } else {
                palette.base()
            };
            let content_width = entry.kind.content_width(width);
            let mut paragraph = Paragraph::new(Text::from(lines)).style(style);
            if !matches!(entry.kind, EntryKind::Tool { compact: true, .. }) {
                paragraph = paragraph.wrap(Wrap { trim: false });
            }
            let body = Rect::new(
                width.saturating_sub(content_width) / 2,
                body_start.saturating_sub(scroll) as u16,
                content_width,
                body_end.saturating_sub(body_start) as u16,
            );
            let tool = entry.tool.as_ref().map(|activity| {
                let control = entry.disclosure_line.and_then(|line| {
                    let row = before + line.checked_sub(1).map(|i| entry.ends[i]).unwrap_or(0);
                    (row >= scroll && row < end_row).then(|| {
                        Rect::new(
                            4.min(width),
                            (row - scroll) as u16,
                            (entry.lines[line].width() as u16)
                                .min(width)
                                .saturating_sub(4),
                            1,
                        )
                    })
                });
                ToolRegion {
                    id: activity.calls[0].id.clone(),
                    body,
                    control,
                }
            });
            visible.push(VisibleEntry {
                panel: Rect::new(
                    0,
                    panel_start.saturating_sub(scroll) as u16,
                    width,
                    panel_end.min(end_row).saturating_sub(panel_start) as u16,
                ),
                body,
                tool,
                input,
                paragraph: paragraph.scroll((body_start.saturating_sub(first_row) as u16, 0)),
            });
            before = panel_end + 1;
            if before >= end_row {
                break;
            }
        }
        Self {
            entries: visible,
            palette,
            hovered: None,
        }
    }
    pub fn tool_regions(&self, area: Rect) -> Vec<ToolRegion> {
        self.entries
            .iter()
            .filter_map(|entry| entry.tool.as_ref())
            .map(|tool| {
                let translate = |rect: Rect| {
                    Rect::new(area.x + rect.x, area.y + rect.y, rect.width, rect.height)
                        .intersection(area)
                };
                ToolRegion {
                    id: tool.id.clone(),
                    body: translate(tool.body),
                    control: tool.control.map(translate),
                }
            })
            .collect()
    }

    pub fn with_hover(mut self, id: Option<String>) -> Self {
        self.hovered = id;
        self
    }
}

impl Widget for Viewport {
    fn render(self, area: Rect, buffer: &mut Buffer) {
        for entry in self.entries {
            let translate = |rect: Rect| {
                Rect::new(area.x + rect.x, area.y + rect.y, rect.width, rect.height)
                    .intersection(area)
            };
            if entry.input {
                Block::default()
                    .borders(Borders::LEFT)
                    .border_style(Style::new().fg(self.palette.border))
                    .style(self.palette.input())
                    .render(translate(entry.panel), buffer);
            }
            entry.paragraph.render(translate(entry.body), buffer);
            if let Some(tool) = entry.tool
                && let Some(control) = tool.control
                && self.hovered.as_deref() == Some(tool.id.as_str())
            {
                buffer.set_style(
                    translate(control),
                    Style::new().fg(self.palette.accent).bold().underlined(),
                );
            }
        }
    }
}

fn resolve_markdown_style(line: &mut Line<'static>, palette: Palette) {
    use ratatui::style::Color;
    let resolve = |mut style: Style| {
        style.fg = style.fg.map(|color| match color {
            Color::Cyan | Color::Magenta => palette.accent,
            Color::DarkGray => palette.muted,
            other => other,
        });
        style.bg = style.bg.map(|color| match color {
            Color::Black => palette.panel,
            other => other,
        });
        style
    };
    line.style = resolve(line.style);
    for span in &mut line.spans {
        span.style = resolve(span.style);
    }
}
