use super::{CompactStatus, Entry, EntryKind, ItemId, content_width, layout::MessagePrefix};
use crate::theme::Palette;
use ratatui::{
    buffer::Buffer,
    layout::Rect,
    style::{Style, Stylize},
    text::{Line, Text},
    widgets::{Block, Paragraph, Widget, Wrap},
};

struct VisibleEntry {
    panel: Rect,
    body: Rect,
    prefix: Option<super::layout::MessagePrefix>,
    prefix_symbol: &'static str,
    prefix_y: u16,
    panel_style: Option<Style>,
    paragraph: Paragraph<'static>,
    item: Option<ItemRegion>,
}

#[derive(Clone)]
pub struct ItemRegion {
    pub id: ItemId,
    pub body: Rect,
    pub expandable: bool,
    pub expanded: bool,
}

pub struct Viewport {
    entries: Vec<VisibleEntry>,
    palette: Palette,
}

impl Viewport {
    pub fn text_regions(&self, area: Rect) -> Vec<Rect> {
        self.entries
            .iter()
            .map(|entry| {
                Rect::new(
                    area.x + entry.body.x,
                    area.y + entry.body.y,
                    entry.body.width,
                    entry.body.height,
                )
                .intersection(area)
            })
            .collect()
    }

    pub(super) fn new(
        entries: &[Entry],
        mut before: usize,
        scroll: usize,
        width: u16,
        height: u16,
        palette: Palette,
        spinner: &'static str,
    ) -> Self {
        let end_row = scroll.saturating_add(height as usize);
        let mut visible = Vec::new();
        for entry in entries {
            let content_width = content_width(width);
            let panel_style = matches!(entry.kind, EntryKind::Input | EntryKind::Compact)
                .then(|| palette.input());
            let layout = entry.kind.layout(content_width);
            let body_rows = entry.ends.last().copied().unwrap_or(0);
            if entry.lines.is_empty() {
                continue;
            }
            let padding = entry.kind.padding();
            let panel_end = before + body_rows + padding * 2;
            let panel_start = before.max(scroll);
            let panel = Rect::new(
                0,
                panel_start.saturating_sub(scroll) as u16,
                width,
                panel_end.min(end_row).saturating_sub(panel_start) as u16,
            );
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
                if matches!(entry.kind, EntryKind::Assistant | EntryKind::Compact) {
                    resolve_markdown_style(&mut line, palette);
                }
                if matches!(entry.kind, EntryKind::Completion) {
                    line = line.fg(palette.muted);
                }
                if matches!(entry.kind, EntryKind::Failure) {
                    line = line.fg(palette.warning);
                }
                if matches!(entry.kind, EntryKind::Compact) && index == 0 {
                    let failed = entry
                        .compaction
                        .as_ref()
                        .is_some_and(|compact| compact.status == CompactStatus::Failed);
                    line = line
                        .fg(if failed {
                            palette.warning
                        } else {
                            palette.muted
                        })
                        .bold();
                }
                if let EntryKind::Tool { failed, compact } = entry.kind {
                    let text = text.to_string();
                    let color = if index == 0 && failed {
                        palette.warning
                    } else if text.starts_with("    + ") {
                        palette.success
                    } else if text.starts_with("    - ") {
                        palette.warning
                    } else {
                        palette.muted
                    };
                    if compact {
                        let mut clipped = String::new();
                        let mut used = 0;
                        let span = ratatui::text::Span::raw(&text);
                        for grapheme in span.styled_graphemes(Style::default()) {
                            let columns = ratatui::text::Span::raw(grapheme.symbol).width();
                            if used + columns > content_width.saturating_sub(1) as usize {
                                break;
                            }
                            clipped.push_str(grapheme.symbol);
                            used += columns;
                        }
                        if Line::raw(&text).width() > content_width as usize {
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
            let style = panel_style.unwrap_or_else(|| palette.base());
            let mut paragraph = Paragraph::new(Text::from(lines)).style(style);
            if !matches!(entry.kind, EntryKind::Tool { compact: true, .. }) {
                paragraph = paragraph.wrap(Wrap { trim: false });
            }
            let body_y = body_start.saturating_sub(scroll) as u16;
            let body_height = body_end.saturating_sub(body_start) as u16;
            let body = layout.content_rect(0, body_y, body_height);
            let item_body = Rect::new(0, body_y, width, body_height);
            let item = entry
                .tool
                .as_ref()
                .map(|activity| ItemRegion {
                    id: ItemId::Tool(activity.calls[0].id.clone()),
                    body: item_body,
                    expandable: entry.revealable,
                    expanded: activity.disclosure.expanded(),
                })
                .or_else(|| {
                    entry.compaction.as_ref().map(|compact| ItemRegion {
                        id: ItemId::Compact(compact.id.clone()),
                        body: panel,
                        expandable: entry.revealable,
                        expanded: compact.expanded,
                    })
                });
            visible.push(VisibleEntry {
                panel,
                body,
                item,
                panel_style,
                prefix: (local_scroll == 0 && start_line == 0)
                    .then_some(layout.prefix)
                    .flatten(),
                prefix_symbol: if entry
                    .compaction
                    .as_ref()
                    .is_some_and(|compact| compact.status == CompactStatus::Pending)
                {
                    spinner
                } else {
                    layout.prefix.map(MessagePrefix::symbol).unwrap_or("")
                },
                prefix_y: body_y,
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
        }
    }
    pub fn item_regions(&self, area: Rect) -> Vec<ItemRegion> {
        self.entries
            .iter()
            .filter_map(|entry| entry.item.as_ref())
            .map(|tool| {
                let translate = |rect: Rect| {
                    Rect::new(area.x + rect.x, area.y + rect.y, rect.width, rect.height)
                        .intersection(area)
                };
                ItemRegion {
                    id: tool.id.clone(),
                    body: translate(tool.body),
                    expandable: tool.expandable,
                    expanded: tool.expanded,
                }
            })
            .collect()
    }
}

impl Widget for Viewport {
    fn render(self, area: Rect, buffer: &mut Buffer) {
        for entry in self.entries {
            let translate = |rect: Rect| {
                Rect::new(area.x + rect.x, area.y + rect.y, rect.width, rect.height)
                    .intersection(area)
            };
            if let Some(style) = entry.panel_style {
                Block::default()
                    .style(style)
                    .render(translate(entry.panel), buffer);
            }
            if let Some(prefix) = entry.prefix {
                let y = area.y + entry.prefix_y;
                if y < area.bottom() && area.width >= 3 && !entry.prefix_symbol.is_empty() {
                    buffer[(area.x, y)]
                        .set_symbol(entry.prefix_symbol)
                        .set_style(
                            Style::new()
                                .fg(match prefix {
                                    MessagePrefix::Activity | MessagePrefix::Completion => {
                                        self.palette.muted
                                    }
                                    MessagePrefix::Failure => self.palette.warning,
                                    MessagePrefix::User | MessagePrefix::Assistant => {
                                        self.palette.accent
                                    }
                                })
                                .bold(),
                        );
                }
            }
            entry.paragraph.render(translate(entry.body), buffer);
            if let Some(tool) = entry.item
                && entry.panel_style.is_none()
            {
                let background = if tool.expanded {
                    self.palette.input().bg.unwrap_or(self.palette.panel)
                } else {
                    self.palette.bg
                };
                buffer.set_style(translate(tool.body), Style::new().bg(background));
            }
        }
    }
}

fn resolve_markdown_style(line: &mut Line<'static>, palette: Palette) {
    use ratatui::style::Color;
    let resolve = |mut style: Style| {
        style.fg = style.fg.map(|color| match color {
            Color::LightRed => palette.markdown.headings[0],
            Color::LightYellow => palette.markdown.headings[1],
            Color::Yellow => palette.markdown.headings[2],
            Color::LightGreen => palette.markdown.headings[3],
            Color::LightBlue => palette.markdown.headings[4],
            Color::LightMagenta => palette.markdown.headings[5],
            Color::Magenta => palette.markdown.inline_code,
            Color::Blue => palette.markdown.link,
            Color::Red => palette.markdown.emphasis,
            Color::Cyan => palette.markdown.list_marker,
            Color::Gray => palette.markdown.quote,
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
