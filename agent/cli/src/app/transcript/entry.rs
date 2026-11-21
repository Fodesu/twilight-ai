use super::{Activity, Compaction, MessageLayout, MessagePrefix, markdown};
use ratatui::{
    text::Line,
    widgets::{Paragraph, Wrap},
};

#[derive(Default)]
pub(super) enum EntryKind {
    Input,
    #[default]
    Assistant,
    Detail,
    Compact,
    Completion,
    Failure,
    Tool {
        failed: bool,
        compact: bool,
    },
}

impl EntryKind {
    pub(super) fn padding(&self) -> usize {
        match self {
            Self::Input | Self::Compact => 1,
            _ => 0,
        }
    }

    pub(super) fn layout(&self, width: u16) -> MessageLayout {
        MessageLayout::new(width, self.prefix())
    }

    fn prefix(&self) -> Option<MessagePrefix> {
        match self {
            Self::Input => Some(MessagePrefix::User),
            Self::Assistant => Some(MessagePrefix::Assistant),
            Self::Compact => Some(MessagePrefix::Activity),
            Self::Completion => Some(MessagePrefix::Completion),
            Self::Failure => Some(MessagePrefix::Failure),
            Self::Detail | Self::Tool { .. } => None,
        }
    }
}

pub(super) fn content_width(width: u16) -> u16 {
    width.max(1)
}

#[derive(Default)]
pub(super) struct Entry {
    pub(super) kind: EntryKind,
    pub(super) lines: Vec<Line<'static>>,
    pub(super) markdown: Option<markdown::Markdown>,
    pub(super) ends: Vec<usize>,
    pub(super) attempt: String,
    pub(super) tool: Option<Activity>,
    pub(super) compaction: Option<Compaction>,
    pub(super) revealable: bool,
}

impl Entry {
    pub(super) fn new(role: &str, text: &str) -> Self {
        let kind = match role {
            "you" => EntryKind::Input,
            "agent" => EntryKind::Assistant,
            "tool" => EntryKind::Tool {
                failed: false,
                compact: true,
            },
            _ => EntryKind::Detail,
        };
        let lines = match &kind {
            EntryKind::Detail => vec![Line::raw(role.to_owned()), Line::default(), Line::default()],
            _ => vec![Line::default()],
        };
        let markdown = matches!(kind, EntryKind::Assistant).then(markdown::Markdown::default);
        let mut entry = Self {
            kind,
            lines,
            markdown,
            ..Self::default()
        };
        entry.append(text);
        if let Some(markdown) = &mut entry.markdown {
            markdown.finish();
        }
        entry
    }

    pub(super) fn append(&mut self, text: &str) {
        if let Some(markdown) = &mut self.markdown {
            markdown.append(text);
            return;
        }
        self.ends.truncate(self.lines.len().saturating_sub(1));
        for (index, mut part) in text.split('\n').enumerate() {
            if index > 0 {
                self.lines.push(Line::default());
            }
            while !part.is_empty() {
                let line = self.lines.last_mut().unwrap();
                if line.spans.is_empty() {
                    line.spans.push(ratatui::text::Span::raw(String::new()));
                }
                let line = line.spans[0].content.to_mut();
                // Bound each item's local Paragraph scroll, including Unicode.
                let mut take = part.len().min(8192 - line.len());
                while !part.is_char_boundary(take) {
                    take -= 1;
                }
                if take == 0 {
                    self.lines.push(Line::default());
                    continue;
                }
                line.push_str(&part[..take]);
                part = &part[take..];
            }
        }
    }

    pub(super) fn measure(&mut self, width: u16) -> usize {
        if let Some(markdown) = &mut self.markdown
            && let Some(changed) = markdown.update(&mut self.lines)
        {
            self.ends.truncate(changed);
        }
        let width = content_width(width);
        let layout = self.kind.layout(width);
        let mut rows = self.ends.last().copied().unwrap_or(0);
        for line in self.lines.iter().skip(self.ends.len()) {
            rows += if matches!(self.kind, EntryKind::Tool { compact: true, .. }) {
                1
            } else {
                Paragraph::new(line.clone())
                    .wrap(Wrap { trim: false })
                    .line_count(layout.content_width)
                    .max(1)
            };
            self.ends.push(rows);
        }
        if self.lines.is_empty() {
            return 0;
        }
        rows + self.kind.padding() * 2 + 1
    }
}
