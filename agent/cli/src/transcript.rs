use crate::theme::Palette;
use ratatui::style::Stylize;
use ratatui::text::{Line, Text};
use ratatui::widgets::{Paragraph, Wrap};
use std::collections::HashMap;

// Prefix row counts support binary-search viewport lookup. Append updates
// only new lines, while a resize invalidates wrapping for the new width.
#[derive(Default)]
pub struct Transcript {
    lines: Vec<Line<'static>>,
    ends: Vec<usize>,
    width: u16,
    roles: HashMap<usize, String>,
    pub scroll: usize,
    pub follow: bool,
}

impl Transcript {
    pub fn is_empty(&self) -> bool {
        self.lines.is_empty()
    }

    pub fn append(&mut self, role: &str, text: &str) {
        self.roles.insert(self.lines.len(), role.to_owned());
        self.lines.push(Line::raw(role.to_owned()));
        for line in text.split('\n') {
            // Keep each virtual item within Paragraph's u16 local scroll.
            let mut start = 0;
            for (index, _) in line.char_indices().skip(1) {
                if index - start >= 8192 {
                    self.lines.push(Line::raw(line[start..index].to_owned()));
                    start = index;
                }
            }
            self.lines.push(Line::raw(line[start..].to_owned()));
        }
        self.lines.push(Line::raw(""));
    }

    fn measure(&mut self, width: u16) {
        let width = width.max(1);
        if self.width != width {
            self.width = width;
            self.ends.clear();
        }
        let mut rows = self.ends.last().copied().unwrap_or(0);
        for line in &self.lines[self.ends.len()..] {
            rows += Paragraph::new(line.clone())
                .wrap(Wrap { trim: false })
                .line_count(width)
                .max(1);
            self.ends.push(rows);
        }
    }

    pub fn viewport(&mut self, width: u16, height: u16, palette: Palette) -> Paragraph<'static> {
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
        let end_row = self.scroll.saturating_add(height as usize);
        let end = (self.ends.partition_point(|end| *end < end_row) + 1).min(self.lines.len());
        let lines = self.lines[start..end]
            .iter()
            .enumerate()
            .map(|(i, line)| {
                let mut line = line.clone();
                if let Some(role) = self.roles.get(&(start + i)) {
                    line = line.fg(palette.role(role)).bold();
                }
                line
            })
            .collect::<Vec<_>>();
        Paragraph::new(Text::from(lines))
            .style(palette.base())
            .wrap(Wrap { trim: false })
            .scroll(((self.scroll - before) as u16, 0))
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
            "300k lines, initial wrap {preparation:?}, 1000 scroll+render frames {:?}, p50 {:?}, p95 {:?}",
            started.elapsed(),
            timings[500],
            timings[950]
        );
        let old_rows = transcript.ends.last().copied().unwrap();
        let _ = transcript.viewport(8, 24, palette);
        assert!(transcript.ends.last().copied().unwrap() > old_rows);
        transcript.append("you", "next message");
        let _ = transcript.viewport(8, 24, palette);
        assert_eq!(transcript.ends.len(), transcript.lines.len());
    }
}
