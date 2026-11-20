// Adapted from OpenAI Codex's markdown_stream.rs. Copyright 2025 OpenAI.
// Licensed under Apache-2.0. See third-party/codex/ for the license and source revision.

/// Raw source and newline commit boundaries survive every transient preview.
#[derive(Default)]
pub(super) struct MarkdownStreamCollector {
    pub buffer: String,
    pub committed_source_len: usize,
    scanned_len: usize,
}

impl MarkdownStreamCollector {
    pub fn push_delta(&mut self, delta: &str) {
        self.buffer.push_str(delta);
    }

    pub fn commit_complete_source(&mut self) {
        if let Some(index) = self.buffer[self.scanned_len..].rfind('\n') {
            self.committed_source_len = self.scanned_len + index + 1;
        }
        self.scanned_len = self.buffer.len();
    }

    pub fn committed_source(&self) -> &str {
        &self.buffer[..self.committed_source_len]
    }

    pub fn pending_source(&self) -> &str {
        &self.buffer[self.committed_source_len..]
    }
}
