use crate::theme::Palette;
use ratatui::widgets::{Paragraph, Wrap};
use std::collections::{HashMap, HashSet};

mod tool;
mod view;
use serde_json::Value;
use tool::{Activity, Call, State};

#[derive(Default)]
enum EntryKind {
    Input,
    #[default]
    Assistant,
    Detail,
    Tool {
        failed: bool,
        compact: bool,
    },
}

impl EntryKind {
    fn padding(&self) -> usize {
        usize::from(matches!(self, Self::Input))
    }

    fn content_width(&self, width: u16) -> u16 {
        width.saturating_sub(self.padding() as u16 * 4).max(1)
    }
}

#[derive(Default)]
struct Entry {
    kind: EntryKind,
    lines: Vec<String>,
    ends: Vec<usize>,
    attempt: String,
    tool: Option<Activity>,
}

impl Entry {
    fn new(role: &str, text: &str) -> Self {
        let kind = match role {
            "you" => EntryKind::Input,
            "agent" => EntryKind::Assistant,
            _ => EntryKind::Detail,
        };
        let lines = match &kind {
            EntryKind::Detail => vec![role.into(), String::new(), String::new()],
            _ => vec![String::new()],
        };
        let mut entry = Self {
            kind,
            lines,
            ..Self::default()
        };
        entry.append(text);
        entry
    }

    fn append(&mut self, text: &str) {
        self.ends.truncate(self.lines.len().saturating_sub(1));
        for (index, mut part) in text.split('\n').enumerate() {
            if index > 0 {
                self.lines.push(String::new());
            }
            while !part.is_empty() {
                let line = self.lines.last_mut().unwrap();
                // Bound each item's local Paragraph scroll, including Unicode.
                let mut take = part.len().min(8192 - line.len());
                while !part.is_char_boundary(take) {
                    take -= 1;
                }
                if take == 0 {
                    self.lines.push(String::new());
                    continue;
                }
                line.push_str(&part[..take]);
                part = &part[take..];
            }
        }
    }

    fn measure(&mut self, width: u16) -> usize {
        let width = self.kind.content_width(width);
        let mut rows = self.ends.last().copied().unwrap_or(0);
        for line in &self.lines[self.ends.len()..] {
            rows += if matches!(self.kind, EntryKind::Tool { compact: true, .. }) {
                1
            } else {
                Paragraph::new(line.as_str())
                    .wrap(Wrap { trim: false })
                    .line_count(width)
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
    tools: HashMap<String, usize>,
    tools_expanded: bool,
    pending_tools: HashSet<String>,
    pub scroll: usize,
    pub follow: bool,
}

impl Transcript {
    pub fn is_empty(&self) -> bool {
        self.entries.iter().all(|entry| entry.lines.is_empty())
    }

    pub fn append(&mut self, role: &str, text: &str) {
        self.entries.push(Entry::new(role, text));
    }

    pub fn tool_call(&mut self, id: &str, name: &str, input: Value) {
        if id.is_empty() || self.tools.contains_key(id) {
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
                tool: Some(Activity {
                    expanded: self.tools_expanded,
                    ..Activity::default()
                }),
                ..Entry::default()
            });
            index
        });
        self.entries[index].tool.as_mut().unwrap().calls.push(call);
        self.tools.insert(id.into(), index);
        self.pending_tools.insert(id.into());
        self.rebuild_tool(index);
    }

    pub fn tool_result(&mut self, id: &str, status: &str, text: &str) {
        if !self.tools.contains_key(id) {
            self.tool_call(id, "Tool", Value::Null);
        }
        if let Some(&index) = self.tools.get(id) {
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
            self.rebuild_tool(index);
        }
    }

    pub fn tool_approval(&mut self, id: &str) {
        if let Some(&index) = self.tools.get(id) {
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
                self.rebuild_tool(index);
            }
        }
    }

    pub fn approval_summary(&self, id: &str) -> String {
        self.tools
            .get(id)
            .and_then(|index| self.entries[*index].tool.as_ref())
            .and_then(|activity| activity.calls.iter().find(|call| call.id == id))
            .map(Call::summary)
            .unwrap_or_else(|| "Tool execution requires your approval".into())
    }

    pub fn finish_tools(&mut self) {
        let pending = std::mem::take(&mut self.pending_tools);
        let mut changed = HashSet::new();
        for id in pending {
            let index = self.tools[&id];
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
            self.rebuild_tool(index);
        }
    }

    pub fn toggle_tools(&mut self) {
        let following = self.follow;
        self.measure(self.width.max(1));
        let index = self.ends.partition_point(|end| *end <= self.scroll);
        let offset = self
            .scroll
            .saturating_sub(index.checked_sub(1).map(|i| self.ends[i]).unwrap_or(0));
        // Rebuild all disclosures in one pass, then restore the top visible entry.
        self.follow = true;
        self.tools_expanded = !self.tools_expanded;
        let indexes = self.tools.values().copied().collect::<HashSet<_>>();
        for index in indexes {
            self.entries[index].tool.as_mut().unwrap().expanded = self.tools_expanded;
            self.rebuild_tool(index);
        }
        self.follow = following;
        if !following {
            self.measure(self.width);
            let offset = self
                .entries
                .get_mut(index)
                .map(|entry| offset.min(entry.measure(self.width).saturating_sub(1)))
                .unwrap_or(0);
            self.scroll = index.checked_sub(1).map(|i| self.ends[i]).unwrap_or(0) + offset;
        }
    }

    fn rebuild_tool(&mut self, index: usize) {
        let old_rows = if !self.follow && self.width > 0 {
            self.measure(self.width);
            (self.ends[index] <= self.scroll).then(|| self.entries[index].measure(self.width))
        } else {
            None
        };
        let activity = self.entries[index].tool.take().unwrap();
        let mut entry = Entry::new("agent", &activity.render());
        entry.kind = EntryKind::Tool {
            failed: activity.failed(),
            compact: !activity.expanded,
        };
        entry.tool = Some(activity);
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
        if entry.attempt != attempt || entry.lines.is_empty() {
            *entry = Entry::new("agent", "");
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
                transcript.toggle_tools();
                assert_eq!(capture(&mut transcript), original);
                transcript.toggle_tools();
                assert_eq!(capture(&mut transcript), original);
                transcript.toggle_tools();
                transcript.scroll = 40;
                transcript.follow = false;
                capture(&mut transcript);
                transcript.toggle_tools();
                transcript.measure(width);
                assert!(transcript.scroll < transcript.ends[0]);
            }
        }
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
