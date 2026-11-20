//! Source-backed incremental Markdown, adapted from OpenAI Codex streaming/render.rs.
//! Copyright 2025 OpenAI. Licensed under Apache-2.0, see third-party/codex/.
//!
//! Retain completed top-level blocks. Reparse the mutable tail once per rendered frame.
//! Reference definitions require a source-wide render. Plain top-level fences append code lines.
mod collector;
mod render;

use collector::MarkdownStreamCollector;
use ratatui::text::Line;
use std::borrow::Cow;

const MAX_PREVIEW_BYTES: usize = 8192;

#[derive(Default)]
pub(super) struct Markdown {
    source: MarkdownStreamCollector,
    stable_source_len: usize,
    stable_rendered_len: usize,
    references: bool,
    fence: Option<OpenFence>,
    dirty: bool,
    finalized: bool,
}

impl Markdown {
    pub fn append(&mut self, delta: &str) {
        self.source.push_delta(delta);
        self.dirty = true;
    }

    pub fn is_empty(&self) -> bool {
        self.source.buffer.is_empty()
    }

    pub fn finish(&mut self) {
        self.finalized = true;
        self.dirty = true;
    }

    pub fn update(&mut self, lines: &mut Vec<Line<'static>>) -> Option<usize> {
        if !self.dirty {
            return None;
        }
        self.dirty = false;
        self.source.commit_complete_source();
        if self.finalized || self.references {
            *lines = render::render(&self.source.buffer).lines;
            return Some(0);
        }
        if let Some(mut fence) = self.fence.take()
            && let Some(changed) = fence.append(&self.source, lines)
        {
            self.fence = Some(fence);
            return Some(changed);
        }

        let pending = self.source.pending_source();
        let preview = bounded_preview(pending);
        let source = if pending.len() > MAX_PREVIEW_BYTES {
            Cow::Owned(format!(
                "{}{}",
                &self.source.committed_source()[self.stable_source_len..],
                preview,
            ))
        } else {
            Cow::Borrowed(&self.source.buffer[self.stable_source_len..])
        };
        let rendered = render::render(&source);
        if rendered.references {
            self.references = true;
            *lines = render::render(&self.source.buffer).lines;
            return Some(0);
        }
        let changed = self.stable_rendered_len;
        lines.truncate(changed);
        let final_start = rendered
            .final_block
            .map(|(offset, _)| self.stable_source_len + offset)
            .unwrap_or(self.stable_source_len);
        if let Some((offset, line)) = rendered.final_block
            && self.stable_source_len + offset < self.source.committed_source_len
        {
            self.stable_source_len += offset;
            self.stable_rendered_len += line;
        }
        lines.extend(rendered.lines);
        self.fence = OpenFence::detect(&self.source, final_start, lines.len());
        Some(changed)
    }
}

/// A disposable preview keeps a pathological incomplete source line bounded, as in Codex.
fn bounded_preview(source: &str) -> Cow<'_, str> {
    if source.len() <= MAX_PREVIEW_BYTES {
        return Cow::Borrowed(source);
    }
    let mut start = source.len() - MAX_PREVIEW_BYTES;
    while !source.is_char_boundary(start) {
        start += 1;
    }
    Cow::Owned(format!("…{}", &source[start..]))
}

/// Conservative append path adapted from Codex streaming/code_fence.rs.
struct OpenFence {
    marker: u8,
    marker_len: usize,
    source_len: usize,
    rendered_len: usize,
}

impl OpenFence {
    fn detect(source: &MarkdownStreamCollector, start: usize, rendered_len: usize) -> Option<Self> {
        if !source.pending_source().is_empty() {
            return None;
        }
        let block = &source.buffer[start..];
        let marker = *block.as_bytes().first()?;
        if !matches!(marker, b'`' | b'~') || block.contains(['\r', '\0']) {
            return None;
        }
        let (opening, code) = block.split_once('\n')?;
        let marker_len = opening.bytes().take_while(|byte| *byte == marker).count();
        if marker_len < 3 || opening[marker_len..].contains(['`', '&', '\\']) {
            return None;
        }
        let fence = Self {
            marker,
            marker_len,
            source_len: source.buffer.len(),
            rendered_len: rendered_len.saturating_sub(1),
        };
        (!fence.possible_closer(code)).then_some(fence)
    }

    fn possible_closer(&self, text: &str) -> bool {
        text.lines().any(|line| {
            line.trim_start_matches([' ', '\t'])
                .bytes()
                .take_while(|byte| *byte == self.marker)
                .count()
                >= self.marker_len
        })
    }

    fn append(
        &mut self,
        source: &MarkdownStreamCollector,
        lines: &mut Vec<Line<'static>>,
    ) -> Option<usize> {
        let delta = &source.buffer[self.source_len..];
        if delta.contains(['\r', '\0']) || self.possible_closer(delta) {
            return None;
        }
        let changed = self.rendered_len;
        lines.truncate(changed);
        lines.extend(render::code_lines(
            &source.buffer[self.source_len..source.committed_source_len],
        ));
        self.source_len = source.committed_source_len;
        self.rendered_len = lines.len();
        if !source.pending_source().is_empty() {
            // Let CommonMark normalize the incomplete line, including EOF indentation.
            let opening = (self.marker as char).to_string().repeat(self.marker_len);
            let preview = format!("{opening}\n{}", bounded_preview(source.pending_source()));
            let mut rendered = render::render(&preview).lines;
            rendered.pop();
            lines.extend(rendered.into_iter().skip(1));
        }
        lines.push(Line::styled(
            "╰─",
            ratatui::style::Style::new().fg(ratatui::style::Color::DarkGray),
        ));
        Some(changed)
    }
}
