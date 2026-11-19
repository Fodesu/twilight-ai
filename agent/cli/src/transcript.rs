use crate::theme::Palette;
use ratatui::widgets::{Paragraph, Wrap};
use std::collections::HashMap;

mod view;

#[derive(Default)]
enum EntryKind {
    Input,
    #[default]
    Assistant,
    Detail,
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
            rows += Paragraph::new(line.as_str())
                .wrap(Wrap { trim: false })
                .line_count(width)
                .max(1);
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
                transcript.append("tool call", "read_file src/main.rs");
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
