use pulldown_cmark::{Event, HeadingLevel, Options, Parser, Tag, TagEnd};
use ratatui::{
    style::{Color, Modifier, Style, Stylize},
    text::{Line, Span},
};

pub(super) struct Rendered {
    pub lines: Vec<Line<'static>>,
    pub final_block: Option<(usize, usize)>,
    pub references: bool,
}

/// Track top-level source boundaries during the same pass that renders the events.
/// Adapted from Codex markdown_render/streaming.rs. Copyright 2025 OpenAI, Apache-2.0.
pub(super) fn render(source: &str) -> Rendered {
    let parser = Parser::new_ext(
        source,
        Options::ENABLE_STRIKETHROUGH | Options::ENABLE_TABLES | Options::ENABLE_TASKLISTS,
    );
    let references = parser.reference_definitions().iter().next().is_some();
    let mut writer = Writer::default();
    let mut depth = 0usize;
    let mut blocks = 0;
    let mut final_block = None;
    for (event, range) in parser.into_offset_iter() {
        if depth == 0 && matches!(&event, Event::Start(_) | Event::Rule | Event::Html(_)) {
            if blocks > 0 {
                writer.blank();
                final_block = Some((range.start, writer.lines.len()));
            }
            blocks += 1;
        }
        match &event {
            Event::Start(_) => depth += 1,
            Event::End(_) => depth = depth.saturating_sub(1),
            _ => {}
        }
        writer.event(event);
    }
    writer.flush();
    Rendered {
        lines: writer.lines,
        final_block,
        references,
    }
}

// These colors are semantic tokens, resolved against the active palette by the viewport.
pub(super) fn code_line(text: &str) -> Line<'static> {
    Line::raw(text.to_owned())
}

pub(super) fn code_lines(text: &str) -> Vec<Line<'static>> {
    let mut lines = Vec::new();
    for mut line in text.lines() {
        loop {
            let mut end = line.len().min(8192);
            while !line.is_char_boundary(end) {
                end -= 1;
            }
            lines.push(code_line(&line[..end]));
            line = &line[end..];
            if line.is_empty() {
                break;
            }
        }
    }
    lines
}

#[derive(Default)]
struct Writer {
    lines: Vec<Line<'static>>,
    spans: Vec<Span<'static>>,
    styles: Vec<Style>,
    lists: Vec<Option<u64>>,
    quotes: usize,
    code: bool,
    code_buffer: String,
    table: Option<Table>,
}

#[derive(Default)]
struct Table {
    rows: Vec<Vec<Line<'static>>>,
    cells: Vec<Line<'static>>,
}

impl Writer {
    fn style(&self) -> Style {
        self.styles.last().copied().unwrap_or_default()
    }

    fn push_style(&mut self, style: Style) {
        self.styles.push(self.style().patch(style));
    }

    fn prefix(&mut self) {
        if self.spans.is_empty() && self.quotes > 0 {
            self.spans.push(Span::styled(
                "> ".repeat(self.quotes),
                Style::new().fg(Color::Gray),
            ));
        }
    }

    fn text(&mut self, text: &str) {
        for (index, part) in text.split('\n').enumerate() {
            if index > 0 {
                self.flush();
            }
            self.prefix();
            if self.table.is_some() {
                self.spans.push(Span::styled(part.to_owned(), self.style()));
                continue;
            }
            // A bounded logical line keeps Ratatui's u16 local scroll valid at narrow widths.
            let mut part = part;
            while !part.is_empty() {
                let bytes = self
                    .spans
                    .iter()
                    .map(|span| span.content.len())
                    .sum::<usize>();
                let mut take = part.len().min(8192usize.saturating_sub(bytes));
                while !part.is_char_boundary(take) {
                    take -= 1;
                }
                if take == 0 {
                    self.flush();
                    self.prefix();
                    continue;
                }
                self.spans
                    .push(Span::styled(part[..take].to_owned(), self.style()));
                part = &part[take..];
            }
        }
    }

    fn flush(&mut self) {
        if !self.spans.is_empty() {
            self.lines.push(Line::from(std::mem::take(&mut self.spans)));
        }
    }

    fn blank(&mut self) {
        self.flush();
        if self.lines.last().is_some_and(|line| line.width() > 0) {
            self.lines.push(Line::default());
        }
    }

    fn event(&mut self, event: Event<'_>) {
        match event {
            Event::Start(Tag::Heading { level, .. }) => {
                self.blank();
                let style = match level {
                    HeadingLevel::H1 => Style::new().fg(Color::LightRed).bold().underlined(),
                    HeadingLevel::H2 => Style::new().fg(Color::LightYellow).bold(),
                    HeadingLevel::H3 => Style::new().fg(Color::Yellow).bold().italic(),
                    HeadingLevel::H4 => Style::new().fg(Color::LightGreen).italic(),
                    HeadingLevel::H5 => Style::new().fg(Color::LightBlue).italic(),
                    HeadingLevel::H6 => Style::new().fg(Color::LightMagenta).italic(),
                };
                self.push_style(style);
                let marker = match level {
                    HeadingLevel::H1 => "◆ ",
                    HeadingLevel::H2 => "◇ ",
                    HeadingLevel::H3 => "▪ ",
                    HeadingLevel::H4 | HeadingLevel::H5 | HeadingLevel::H6 => "· ",
                };
                self.text(marker);
            }
            Event::End(TagEnd::Heading(_)) => {
                self.flush();
                self.styles.pop();
            }
            Event::Start(Tag::Emphasis) => self.push_style(Style::new().fg(Color::Red).italic()),
            Event::Start(Tag::Strong) => self.push_style(Style::new().fg(Color::Red).bold()),
            Event::Start(Tag::Strikethrough) => {
                self.push_style(Style::new().add_modifier(Modifier::CROSSED_OUT))
            }
            Event::Start(Tag::Link { .. }) => {
                self.push_style(Style::new().fg(Color::Blue).underlined())
            }
            Event::End(
                TagEnd::Emphasis | TagEnd::Strong | TagEnd::Strikethrough | TagEnd::Link,
            ) => {
                self.styles.pop();
            }
            Event::Code(text) => {
                self.push_style(Style::new().fg(Color::Magenta));
                self.text(&text);
                self.styles.pop();
            }
            Event::Start(Tag::CodeBlock(_)) => {
                self.flush();
                self.code = true;
            }
            Event::End(TagEnd::CodeBlock) => {
                self.lines
                    .extend(code_lines(&std::mem::take(&mut self.code_buffer)));
                self.code = false;
            }
            Event::Text(text) if self.code => {
                self.code_buffer.push_str(&text);
                if let Some(end) = self.code_buffer.rfind('\n') {
                    self.lines.extend(code_lines(&self.code_buffer[..=end]));
                    self.code_buffer.drain(..=end);
                }
            }
            Event::Text(text) | Event::Html(text) | Event::InlineHtml(text) => self.text(&text),
            Event::SoftBreak | Event::HardBreak => {
                self.flush();
            }
            Event::Rule => self
                .lines
                .push(Line::styled("────────", Style::new().fg(Color::DarkGray))),
            Event::Start(Tag::List(start)) => {
                self.flush();
                self.lists.push(start);
            }
            Event::End(TagEnd::List(_)) => {
                self.flush();
                self.lists.pop();
            }
            Event::Start(Tag::Item) => {
                self.flush();
                self.prefix();
                let indent = "  ".repeat(self.lists.len().saturating_sub(1));
                let marker = match self.lists.last_mut() {
                    Some(Some(number)) => {
                        let marker = format!("{number}. ");
                        *number += 1;
                        marker
                    }
                    _ => "• ".into(),
                };
                self.spans.push(Span::styled(
                    format!("{indent}{marker}"),
                    Style::new().fg(Color::Cyan),
                ));
            }
            Event::End(TagEnd::Item | TagEnd::Paragraph) => self.flush(),
            Event::Start(Tag::BlockQuote(_)) => {
                self.flush();
                self.quotes += 1;
                self.push_style(Style::new().fg(Color::Gray));
            }
            Event::End(TagEnd::BlockQuote(_)) => {
                self.flush();
                self.quotes = self.quotes.saturating_sub(1);
                self.styles.pop();
            }
            Event::TaskListMarker(checked) => self.text(if checked { "☑ " } else { "☐ " }),
            Event::Start(Tag::Table(_)) => {
                self.flush();
                self.table = Some(Table::default());
            }
            Event::End(TagEnd::TableCell) => {
                if let Some(table) = &mut self.table {
                    table
                        .cells
                        .push(Line::from(std::mem::take(&mut self.spans)));
                }
            }
            Event::End(TagEnd::TableHead | TagEnd::TableRow) => {
                if let Some(table) = &mut self.table {
                    table.rows.push(std::mem::take(&mut table.cells));
                }
            }
            Event::End(TagEnd::Table) => self.finish_table(),
            _ => {}
        }
    }

    fn finish_table(&mut self) {
        let Some(table) = self.table.take() else {
            return;
        };
        let Some(headers) = table.rows.first() else {
            return;
        };
        for (row_index, row) in table.rows.iter().skip(1).enumerate() {
            if row_index > 0 {
                self.lines.push(Line::default());
            }
            for (column, value) in row.iter().enumerate() {
                let header = headers.get(column).map_or_else(
                    || format!("Column {}", column + 1),
                    |header| header.to_string(),
                );
                let mut spans = vec![Span::styled(
                    format!("  {header}: "),
                    Style::new().fg(Color::DarkGray).bold(),
                )];
                spans.extend(value.spans.iter().cloned());
                self.lines.push(Line::from(spans));
            }
        }
    }
}
