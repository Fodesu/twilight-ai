use crate::theme::Palette;
use ratatui::{
    text::Line,
    widgets::{Paragraph, Wrap},
};
use std::collections::{HashMap, HashSet};

mod compaction;
mod layout;
mod markdown;
mod tool;
mod view;
pub use compaction::CompactStatus;
use compaction::{Compaction, Spinner};
use layout::{MessageLayout, MessagePrefix};
use serde_json::Value;
pub use tool::ApprovalDetails;
use tool::{Activity, Call, State};
pub use view::ItemRegion;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ItemId {
    Tool(String),
    Compact(String),
}

#[derive(Default)]
enum EntryKind {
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
    fn padding(&self) -> usize {
        match self {
            Self::Input => 1,
            Self::Compact => 1,
            _ => 0,
        }
    }

    fn layout(&self, width: u16) -> MessageLayout {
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

fn content_width(width: u16) -> u16 {
    width.max(1)
}

pub(crate) fn prefix_gutter(width: u16) -> u16 {
    if width > 2 { 2 } else { 0 }
}

#[derive(Default)]
struct Entry {
    kind: EntryKind,
    lines: Vec<Line<'static>>,
    markdown: Option<markdown::Markdown>,
    ends: Vec<usize>,
    attempt: String,
    tool: Option<Activity>,
    compaction: Option<Compaction>,
    revealable: bool,
}

impl Entry {
    fn new(role: &str, text: &str) -> Self {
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

    fn append(&mut self, text: &str) {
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

    fn measure(&mut self, width: u16) -> usize {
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

// Two levels of prefix row counts locate visible entries and lines. Streaming
// invalidates only the growing line and subsequent entry offsets.
#[derive(Default)]
pub struct Transcript {
    entries: Vec<Entry>,
    ends: Vec<usize>,
    width: u16,
    streaming: HashMap<String, usize>,
    items: HashMap<ItemId, usize>,
    pending_tools: HashSet<String>,
    pending_compactions: HashSet<String>,
    spinner: Spinner,
    pub scroll: usize,
    pub follow: bool,
}

impl Transcript {
    pub fn is_empty(&self) -> bool {
        self.entries.iter().all(|entry| {
            entry.lines.is_empty()
                && entry
                    .markdown
                    .as_ref()
                    .is_none_or(markdown::Markdown::is_empty)
        })
    }

    pub fn append(&mut self, role: &str, text: &str) {
        self.entries.push(Entry::new(role, text));
    }

    pub fn turn_completed(&mut self, text: &str) {
        self.entries.push(Entry {
            kind: EntryKind::Completion,
            lines: vec![Line::raw(text.to_owned())],
            ..Entry::default()
        });
    }

    pub fn turn_failed(&mut self, text: &str) {
        self.entries.push(Entry {
            kind: EntryKind::Failure,
            lines: text
                .lines()
                .map(|line| Line::raw(line.to_owned()))
                .collect(),
            ..Entry::default()
        });
    }

    pub fn tick(&mut self, now: std::time::Instant) -> bool {
        if self.pending_compactions.is_empty() {
            self.spinner = Spinner::default();
            return false;
        }
        self.spinner.tick(now)
    }

    pub fn tool_call(&mut self, id: &str, name: &str, input: Value) {
        let item = ItemId::Tool(id.to_owned());
        if id.is_empty() || self.items.contains_key(&item) {
            return;
        }
        let call = Call::new(id, name, input);
        let last = self.entries.len().checked_sub(1);
        let group = last.filter(|index| {
            self.entries[*index].tool.as_ref().is_some_and(|activity| {
                activity.exploration()
                    && call.exploration()
                    && activity.calls.len() < 12
                    && !activity.failed()
            })
        });
        let index = group.unwrap_or_else(|| {
            let index = self.entries.len();
            self.entries.push(Entry {
                tool: Some(Activity::default()),
                ..Entry::default()
            });
            index
        });
        self.entries[index].tool.as_mut().unwrap().calls.push(call);
        self.items.insert(item, index);
        self.pending_tools.insert(id.into());
        self.rebuild_item(index);
    }

    pub fn tool_result(&mut self, id: &str, status: &str, text: &str) {
        let item = ItemId::Tool(id.to_owned());
        if !self.items.contains_key(&item) {
            self.tool_call(id, "Tool", Value::Null);
        }
        if let Some(&index) = self.items.get(&item) {
            let call = self.entries[index]
                .tool
                .as_mut()
                .unwrap()
                .calls
                .iter_mut()
                .find(|call| call.id == id)
                .unwrap();
            call.complete(status, text);
            self.pending_tools.remove(id);
            self.rebuild_item(index);
        }
    }

    pub fn tool_approval(&mut self, id: &str) {
        if let Some(&index) = self.items.get(&ItemId::Tool(id.to_owned())) {
            let call = self.entries[index]
                .tool
                .as_mut()
                .unwrap()
                .calls
                .iter_mut()
                .find(|call| call.id == id)
                .unwrap();
            if call.state == State::Pending {
                call.state = State::Approval;
                self.rebuild_item(index);
            }
        }
    }

    pub fn approval_details(&self, id: &str, payload: &Value) -> ApprovalDetails {
        self.items
            .get(&ItemId::Tool(id.to_owned()))
            .and_then(|index| self.entries[*index].tool.as_ref())
            .and_then(|activity| activity.calls.iter().find(|call| call.id == id))
            .map(Call::approval_details)
            .unwrap_or_else(|| ApprovalDetails {
                lines: serde_json::to_string_pretty(payload)
                    .unwrap_or_default()
                    .lines()
                    .map(str::to_owned)
                    .collect(),
                ..ApprovalDetails::default()
            })
    }

    pub fn finish_tools(&mut self) {
        let pending = std::mem::take(&mut self.pending_tools);
        let mut changed = HashSet::new();
        for id in pending {
            let index = self.items[&ItemId::Tool(id.clone())];
            let activity = self.entries[index].tool.as_mut().unwrap();
            let call = activity
                .calls
                .iter_mut()
                .find(|call| call.id == id)
                .unwrap();
            call.state = State::Stopped;
            changed.insert(index);
        }
        for index in changed {
            self.rebuild_item(index);
        }
    }

    pub fn compact(&mut self, id: &str, status: CompactStatus, text: &str) {
        let item = ItemId::Compact(id.to_owned());
        if status == CompactStatus::Pending {
            self.pending_compactions.insert(id.to_owned());
        } else {
            self.pending_compactions.remove(id);
        }
        let index = if let Some(&index) = self.items.get(&item) {
            if !self.entries[index]
                .compaction
                .as_mut()
                .unwrap()
                .update(status, text)
            {
                return;
            }
            index
        } else {
            let index = self.entries.len();
            self.entries.push(Entry {
                compaction: Some(Compaction::new(id, status, text)),
                ..Entry::default()
            });
            self.items.insert(item, index);
            index
        };
        self.rebuild_item(index);
    }

    pub fn toggle_item(&mut self, id: &ItemId) {
        let Some(&target) = self.items.get(id) else {
            return;
        };
        if !self.entries[target].revealable {
            return;
        }
        self.measure(self.width.max(1));
        let index = self.ends.partition_point(|end| *end <= self.scroll);
        let offset = self
            .scroll
            .saturating_sub(index.checked_sub(1).map(|i| self.ends[i]).unwrap_or(0));
        // An explicit disclosure keeps the reading anchor, including at the live tail.
        self.follow = true;
        let expanded = if let Some(activity) = &mut self.entries[target].tool {
            &mut activity.expanded
        } else {
            &mut self.entries[target].compaction.as_mut().unwrap().expanded
        };
        *expanded = !*expanded;
        let collapsed = !*expanded;
        self.rebuild_item(target);
        self.follow = false;
        self.measure(self.width);
        let offset = if index == target && collapsed {
            // Collapsing from deep inside a result brings its summary back into view.
            0
        } else {
            self.entries
                .get_mut(index)
                .map(|entry| offset.min(entry.measure(self.width).saturating_sub(1)))
                .unwrap_or(0)
        };
        self.scroll = index.checked_sub(1).map(|i| self.ends[i]).unwrap_or(0) + offset;
    }

    fn rebuild_item(&mut self, index: usize) {
        let old_rows = if !self.follow && self.width > 0 {
            self.measure(self.width);
            (self.ends[index] <= self.scroll).then(|| self.entries[index].measure(self.width))
        } else {
            None
        };
        let mut entry = if let Some(activity) = self.entries[index].tool.take() {
            let (text, revealable) = activity.render();
            let mut entry = Entry::new("tool", &text);
            entry.revealable = revealable;
            entry.kind = EntryKind::Tool {
                failed: activity.failed(),
                compact: !activity.expanded,
            };
            entry.tool = Some(activity);
            entry
        } else {
            let mut compaction = self.entries[index].compaction.take().unwrap();
            Entry {
                kind: EntryKind::Compact,
                lines: compaction.render(),
                revealable: compaction.revealable(),
                compaction: Some(compaction),
                ..Entry::default()
            }
        };
        if let Some(old_rows) = old_rows {
            self.scroll = self
                .scroll
                .saturating_sub(old_rows)
                .saturating_add(entry.measure(self.width));
        }
        self.entries[index] = entry;
        self.ends.truncate(index);
    }

    pub fn stream_delta(&mut self, id: &str, attempt: &str, delta: &str) {
        if delta.is_empty() {
            return;
        }
        let index = *self.streaming.entry(id.to_owned()).or_insert_with(|| {
            let index = self.entries.len();
            self.entries.push(Entry::default());
            index
        });
        let entry = &mut self.entries[index];
        if entry.attempt != attempt || entry.markdown.is_none() {
            *entry = Entry {
                markdown: Some(markdown::Markdown::default()),
                ..Entry::default()
            };
            entry.attempt = attempt.to_owned();
        }
        entry.append(delta);
        self.ends.truncate(index);
    }

    pub fn reset_stream(&mut self, id: &str) {
        if let Some(&index) = self.streaming.get(id) {
            self.entries[index] = Entry::default();
            self.ends.truncate(index);
        }
    }

    pub fn commit_stream(&mut self, id: &str, text: &str) {
        if let Some(index) = self.streaming.remove(id) {
            self.entries[index] = if text.is_empty() {
                Entry::default()
            } else {
                Entry::new("agent", text)
            };
            self.ends.truncate(index);
        } else if !text.is_empty() {
            self.append("agent", text);
        }
    }

    pub fn discard_streams(&mut self) {
        for (_, index) in self.streaming.drain() {
            self.entries[index] = Entry::default();
            self.ends.truncate(index);
        }
    }

    fn measure(&mut self, width: u16) {
        let width = width.max(1);
        if self.width != width {
            self.width = width;
            self.ends.clear();
            for entry in &mut self.entries {
                entry.ends.clear();
            }
        }
        let mut rows = self.ends.last().copied().unwrap_or(0);
        for entry in &mut self.entries[self.ends.len()..] {
            rows += entry.measure(width);
            self.ends.push(rows);
        }
    }

    pub fn viewport(&mut self, width: u16, height: u16, palette: Palette) -> view::Viewport {
        self.measure(width);
        let max_scroll = self
            .ends
            .last()
            .copied()
            .unwrap_or(0)
            .saturating_sub(height as usize);
        if self.follow {
            self.scroll = max_scroll;
        }
        self.scroll = self.scroll.min(max_scroll);
        if self.scroll == max_scroll {
            self.follow = true;
        }
        let start = self.ends.partition_point(|end| *end <= self.scroll);
        let before = start
            .checked_sub(1)
            .map(|index| self.ends[index])
            .unwrap_or(0);
        view::Viewport::new(
            &self.entries[start..],
            before,
            self.scroll,
            width,
            height,
            palette,
            self.spinner.symbol(),
        )
    }

    pub fn move_by(&mut self, rows: isize) {
        self.follow = false;
        self.scroll = self.scroll.saturating_add_signed(rows);
    }

    pub fn tail(&mut self) {
        self.follow = true;
    }
}

#[cfg(test)]
mod features {
    use super::*;
    use ratatui::{buffer::Buffer, layout::Rect, widgets::Widget};
    use std::time::Instant;

    #[test]
    fn markdown_uses_semantic_colors_and_inherits_background_for_inline_code() {
        let source = "# HeadingOne\n\n## HeadingTwo\n\n### HeadingThree\n\n#### HeadingFour\n\n##### HeadingFive\n\n###### HeadingSix\n\nPlain `inline_token` end\n\n**strong_token** *emphasis_token*\n\n[link_token](https://example.com)\n\n> quote_token\n\n- item_token\n\n| Name | Value |\n| --- | --- |\n| Path | `table_token` |\n\n**`nested_token`**\n\n```rust\nblock_token\n```";
        let mut transcript = Transcript::default();
        transcript.append("agent", source);
        // Reuse cached Markdown while switching themes and terminal sizes.
        for theme in crate::theme::Theme::ALL {
            for width in [80, 24] {
                let palette = theme.palette();
                let area = Rect::new(0, 0, width, 60);
                let mut buffer = Buffer::empty(area);
                buffer.set_style(area, palette.base());
                transcript
                    .viewport(width, area.height, palette)
                    .render(area, &mut buffer);
                let locate = |text: &str| {
                    (0..area.height)
                        .find_map(|y| {
                            let line = (0..width)
                                .map(|x| buffer[(x, y)].symbol())
                                .collect::<String>();
                            line.find(text)
                                .map(|byte| (Line::raw(&line[..byte]).width() as u16, y))
                        })
                        .unwrap_or_else(|| panic!("missing {text} in {theme:?} at width {width}"))
                };
                for token in ["inline_token", "table_token", "nested_token"] {
                    let (x, y) = locate(token);
                    for x in x..x + token.len() as u16 {
                        assert_eq!(buffer[(x, y)].bg, palette.bg, "{theme:?} {token}");
                        assert_eq!(
                            buffer[(x, y)].fg,
                            palette.markdown.inline_code,
                            "{theme:?} {token}"
                        );
                    }
                }
                for (token, color) in [
                    ("HeadingOne", palette.markdown.headings[0]),
                    ("HeadingTwo", palette.markdown.headings[1]),
                    ("HeadingThree", palette.markdown.headings[2]),
                    ("HeadingFour", palette.markdown.headings[3]),
                    ("HeadingFive", palette.markdown.headings[4]),
                    ("HeadingSix", palette.markdown.headings[5]),
                    ("link_token", palette.markdown.link),
                    ("strong_token", palette.markdown.emphasis),
                    ("emphasis_token", palette.markdown.emphasis),
                    (">", palette.markdown.quote),
                ] {
                    assert_eq!(buffer[locate(token)].fg, color, "{theme:?} {token}");
                }
                assert_eq!(
                    buffer[locate("• item_token")].fg,
                    palette.markdown.list_marker,
                    "{theme:?} markdown bullet"
                );
                let heading = &buffer[locate("◆ HeadingOne")];
                assert!(
                    heading
                        .modifier
                        .contains(ratatui::style::Modifier::UNDERLINED)
                );
                assert!(heading.modifier.contains(ratatui::style::Modifier::BOLD));
                assert!(!buffer.content.iter().any(|cell| cell.symbol() == "╭"));
                assert_eq!(buffer[locate("block_token")].bg, palette.bg);
            }
        }
        let palette = crate::theme::Theme::Catppuccin.palette();
        assert_eq!(palette.markdown.inline_code, palette.success);
        assert_eq!(
            palette.markdown.headings[0],
            ratatui::style::Color::Rgb(0xf3, 0x8b, 0xa8)
        );
        assert_eq!(palette.panel, ratatui::style::Color::Rgb(0x39, 0x39, 0x47));
        let palette = crate::theme::Theme::CatppuccinLatte.palette();
        assert_eq!(palette.panel, ratatui::style::Color::Rgb(0xe5, 0xe7, 0xeb));
    }

    #[test]
    fn markdown_tables_render_as_readable_fields_at_narrow_widths() {
        let source = "| Name | Value |\n| --- | --- |\n| Path | `src/main.rs` |\n| Description | A long value that should wrap without breaking the field labels |";
        for width in [80, 24] {
            let palette = crate::theme::Theme::Catppuccin.palette();
            let area = Rect::new(0, 0, width, 12);
            let mut buffer = Buffer::empty(area);
            buffer.set_style(area, palette.base());
            let mut transcript = Transcript::default();
            transcript.append("agent", source);
            transcript
                .viewport(width, area.height, palette)
                .render(area, &mut buffer);

            let rendered = (0..area.height)
                .map(|y| {
                    (0..width)
                        .map(|x| buffer[(x, y)].symbol())
                        .collect::<String>()
                })
                .collect::<Vec<_>>()
                .join("\n");
            assert!(rendered.contains("Name: Path"), "{rendered}");
            assert!(rendered.contains("Value: src/main.rs"), "{rendered}");
            assert!(rendered.contains("Name: Description"), "{rendered}");
            assert!(!rendered.contains('│'), "{rendered}");
        }
    }

    #[test]
    fn styled_messages_match_full_render_at_scrolled_and_resized_viewports() {
        for theme in crate::theme::Theme::ALL {
            for width in [80, 24, 8, 1] {
                let palette = theme.palette();
                let mut transcript = Transcript::default();
                transcript.append(
                    "you",
                    &format!("START\n{}\nEND", "中文 👩‍💻 long input ".repeat(20)),
                );
                transcript.tool_call(
                    "read",
                    "read_file",
                    serde_json::json!({"path":"src/main.rs"}),
                );
                transcript.tool_result("read", "success", r#"{"text":"line one\n第二行"}"#);
                transcript.tool_call(
                    "shell",
                    "shell",
                    serde_json::json!({"command":"printf '中文👩‍💻é'"}),
                );
                transcript.tool_result("shell", "success", &serde_json::json!({"exitCode":1,"output":"long 中文 line ".repeat(80)+"\nlast"}).to_string());
                transcript.stream_delta("step", "attempt", "Response e\u{301}\n\ncontinues here");
                transcript.append("you", "Second input\n\nwith blank lines");
                transcript.append("agent", "Final response");
                transcript.compact("compact", CompactStatus::Pending, "");
                transcript.compact("compact", CompactStatus::Applied, "# Context\n\n**Retain** 中文 👩‍💻\n\n- Next task\n\n```rust\nlet ready = true;\n```");
                transcript.toggle_item(&ItemId::Compact("compact".into()));
                transcript.measure(width);
                let total = transcript.ends.last().copied().unwrap() as u16;
                let full_area = Rect::new(0, 0, width, total);
                let mut reference = Buffer::empty(full_area);
                reference.set_style(full_area, palette.base());
                transcript
                    .viewport(width, total, palette)
                    .render(full_area, &mut reference);
                let height = 7;
                for offset in (0..total.saturating_sub(height)).step_by(3) {
                    transcript.follow = false;
                    transcript.scroll = offset as usize;
                    let area = Rect::new(3, 2, width, height);
                    let mut actual = Buffer::empty(area);
                    actual.set_style(area, palette.base());
                    transcript
                        .viewport(width, height, palette)
                        .render(area, &mut actual);
                    for y in 0..height {
                        for x in 0..width {
                            assert_eq!(
                                actual[(x + area.x, y + area.y)],
                                reference[(x, y + offset)],
                                "{theme:?} width {width} scroll {offset} cell ({x}, {y})"
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn user_and_assistant_messages_share_prefix_columns_across_wrapped_lines() {
        for theme in crate::theme::Theme::ALL {
            let palette = theme.palette();
            let mut transcript = Transcript::default();
            transcript.append("you", "user-message-wraps-across-several-terminal-rows");
            transcript.append(
                "agent",
                "assistant-message-wraps-across-several-terminal-rows",
            );
            let width = 12;
            transcript.measure(width);
            let height = *transcript.ends.last().unwrap() as u16;
            let area = Rect::new(0, 0, width, height);
            let mut buffer = Buffer::empty(area);
            buffer.set_style(area, palette.base());
            transcript
                .viewport(width, height, palette)
                .render(area, &mut buffer);

            for marker in ["›", "•"] {
                let first_row = (0..height)
                    .find(|y| buffer[(0, *y)].symbol() == marker)
                    .unwrap_or_else(|| panic!("missing {marker} for {theme:?}"));
                assert_ne!(buffer[(2, first_row)].symbol(), " ", "{theme:?} {marker}");
                let next_row = first_row + 1;
                assert!(next_row < height);
                assert_eq!(buffer[(0, next_row)].symbol(), " ", "{theme:?} {marker}");
                assert_eq!(buffer[(1, next_row)].symbol(), " ", "{theme:?} {marker}");
                assert_ne!(buffer[(2, next_row)].symbol(), " ", "{theme:?} {marker}");
            }
        }
    }

    #[test]
    fn tool_disclosure_and_late_results_preserve_scrolled_history() {
        for theme in crate::theme::Theme::ALL {
            for width in [80, 24, 8] {
                let palette = theme.palette();
                let area = Rect::new(0, 0, width, 7);
                let mut transcript = Transcript::default();
                transcript.tool_call("run", "shell", serde_json::json!({"command":"check"}));
                transcript.append("agent", "ANCHOR\nThis response stays visible\n中文 é 👩‍💻");
                transcript.append("agent", &"Later history\n".repeat(30));
                transcript.measure(width);
                transcript.scroll = transcript.ends[0];
                let capture = |transcript: &mut Transcript| {
                    let mut buffer = Buffer::empty(area);
                    buffer.set_style(area, palette.base());
                    transcript
                        .viewport(width, area.height, palette)
                        .render(area, &mut buffer);
                    buffer
                };
                let original = capture(&mut transcript);
                transcript.tool_result(
                    "run",
                    "success",
                    &serde_json::json!({"exitCode":0, "output":"Retained output\n".repeat(60)})
                        .to_string(),
                );
                assert_eq!(capture(&mut transcript), original);
                transcript.toggle_item(&ItemId::Tool("run".into()));
                assert_eq!(capture(&mut transcript), original);
                transcript.toggle_item(&ItemId::Tool("run".into()));
                assert_eq!(capture(&mut transcript), original);
                transcript.toggle_item(&ItemId::Tool("run".into()));
                transcript.scroll = 40;
                transcript.follow = false;
                capture(&mut transcript);
                transcript.toggle_item(&ItemId::Tool("run".into()));
                transcript.measure(width);
                assert!(transcript.scroll < transcript.ends[0]);
            }
        }
    }

    #[test]
    fn incremental_markdown_matches_complete_source_across_chunks_themes_and_resizes() {
        let cases = [
            "# Heading\n\nHello **bold** and *italic*, `code`, ~~removed~~ and [link](https://example.com).\n\nLast 中文 👩‍💻 é line",
            "Paragraph\n---\n\n- first\n- second\n  - nested\n\n  another paragraph\n\n> quote\n> next\n\n1. ordered\n2. next\n\n- [x] done\n- [ ] todo\n",
            "Intro\n\n| Name | Value |\n| --- | --- |\n| **中文** | 123 |\n| Other | `code` |\n\nAfter the table",
            "Before\n\n```rust\nfn main() {\n\n    println!(\"中文\");\n}\n```\n\nAfter\n\n~~~text\nremaining\n",
            "[label][target]\n\nStable paragraph\n\n[target]: https://example.com\n\nFinal [label][target]",
            "First\n\n<div>html</div>\n\nEnd\n",
        ];
        for theme in crate::theme::Theme::ALL {
            for source in cases {
                for chunk_size in [1, 7, 23] {
                    let mut transcript = Transcript::default();
                    transcript.tail();
                    let mut raw = String::new();
                    let chars = source.chars().collect::<Vec<_>>();
                    for (step, chunk) in chars.chunks(chunk_size).enumerate() {
                        let delta = chunk.iter().collect::<String>();
                        raw.push_str(&delta);
                        transcript.stream_delta("step", "attempt", &delta);
                        let width = [80, 24, 8, 1][step % 4];
                        let area = Rect::new(2, 3, width, 32);
                        let mut actual = Buffer::empty(area);
                        let mut expected = Buffer::empty(area);
                        actual.set_style(area, theme.palette().base());
                        expected.set_style(area, theme.palette().base());
                        transcript
                            .viewport(width, 32, theme.palette())
                            .render(area, &mut actual);
                        let mut reference = Transcript::default();
                        reference.append("agent", &raw);
                        reference.tail();
                        reference
                            .viewport(width, 32, theme.palette())
                            .render(area, &mut expected);
                        assert_eq!(
                            actual, expected,
                            "{theme:?} chunk {chunk_size}, source {raw:?}"
                        );
                    }
                    let before = transcript.entries[0].lines.clone();
                    transcript.commit_stream("step", source);
                    transcript.measure(80);
                    assert_eq!(
                        transcript.entries[0].lines, before,
                        "final source {source:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn markdown_stream_bounds_preview_and_appends_large_fences_without_reparsing_history() {
        let palette = crate::theme::Theme::default().palette();
        let mut transcript = Transcript::default();
        transcript.tail();
        transcript.stream_delta("long", "attempt", &"中文".repeat(20_000));
        transcript.viewport(80, 24, palette);
        assert!(
            transcript.entries[0]
                .lines
                .iter()
                .map(|line| line.to_string().len())
                .sum::<usize>()
                <= 8200
        );
        transcript.commit_stream("long", &"中文".repeat(20_000));
        transcript.viewport(80, 24, palette);
        assert_eq!(
            transcript.entries[0]
                .lines
                .iter()
                .map(|line| line.to_string().len())
                .sum::<usize>(),
            120_000
        );

        let mut transcript = Transcript::default();
        transcript.tail();
        transcript.stream_delta("fence", "attempt", "# Build\n\n```rust\n");
        transcript.viewport(80, 24, palette);
        let mut timings = Vec::new();
        for line in 0..10_000 {
            let started = Instant::now();
            transcript.stream_delta("fence", "attempt", &format!("let value_{line} = {line};\n"));
            transcript.viewport(80, 24, palette);
            timings.push(started.elapsed());
        }
        timings.sort();
        eprintln!(
            "10k streamed code lines, append+layout p50 {:?}, p95 {:?}",
            timings[5000], timings[9500]
        );
        assert!(transcript.scroll > 9_900);
        transcript.stream_delta("fence", "attempt", "```\n\n**Complete**");
        transcript.viewport(80, 24, palette);
        assert!(
            transcript.entries[0]
                .lines
                .last()
                .unwrap()
                .to_string()
                .contains("Complete")
        );
    }

    #[test]
    fn long_unicode_transcript_scrolls_beyond_u16_and_resizes() {
        let mut transcript = Transcript::default();
        for _ in 0..100_000 {
            transcript.append("agent", "中文 mixed words and a_long_identifier");
        }
        transcript.tail();
        let started = Instant::now();
        let palette = crate::theme::Theme::default().palette();
        let _ = transcript.viewport(80, 24, palette);
        assert!(transcript.scroll > 65_535);
        let preparation = started.elapsed();
        let started = Instant::now();
        let mut timings = Vec::new();
        let area = Rect::new(0, 0, 80, 24);
        let mut buffer = Buffer::empty(area);
        for _ in 0..1000 {
            let frame_started = Instant::now();
            transcript.move_by(-1);
            transcript
                .viewport(80, 24, palette)
                .render(area, &mut buffer);
            timings.push(frame_started.elapsed());
        }
        timings.sort();
        eprintln!(
            "100k messages, initial wrap {preparation:?}, 1000 scroll+render frames {:?}, p50 {:?}, p95 {:?}",
            started.elapsed(),
            timings[500],
            timings[950]
        );
        let old_rows = transcript.ends.last().copied().unwrap();
        let _ = transcript.viewport(8, 24, palette);
        assert!(transcript.ends.last().copied().unwrap() > old_rows);
        transcript.append("you", "next message");
        let _ = transcript.viewport(8, 24, palette);
        assert_eq!(transcript.ends.len(), transcript.entries.len());
    }
}
