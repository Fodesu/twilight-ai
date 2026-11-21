use crate::theme::Palette;
use crossterm::event::{KeyCode, KeyEvent};
use ratatui::{
    Frame,
    layout::Rect,
    style::{Style, Stylize},
    text::Line,
    widgets::{Block, BorderType, Clear, Paragraph, Wrap},
};
use std::collections::BTreeMap;

#[derive(Default)]
pub(super) struct Warnings {
    entries: BTreeMap<String, String>,
    pub open: bool,
    pub scroll: u16,
}

impl Warnings {
    pub fn update(&mut self, source: &str, text: &str) {
        let text = text.trim();
        if text.is_empty() {
            self.entries.remove(source);
        } else {
            self.entries
                .insert(source.into(), text.chars().take(4096).collect());
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn handle_key(&mut self, key: KeyEvent) -> bool {
        if key.code == KeyCode::F(2) {
            self.open = !self.open && !self.entries.is_empty();
            self.scroll = 0;
            return true;
        }
        if !self.open {
            return false;
        }
        match key.code {
            KeyCode::Esc => self.open = false,
            KeyCode::Up => self.scroll = self.scroll.saturating_sub(1),
            KeyCode::Down => self.scroll = self.scroll.saturating_add(1),
            KeyCode::PageUp => self.scroll = self.scroll.saturating_sub(10),
            KeyCode::PageDown => self.scroll = self.scroll.saturating_add(10),
            KeyCode::Home => self.scroll = 0,
            KeyCode::End => self.scroll = u16::MAX,
            _ => {}
        }
        true
    }

    pub fn draw(&mut self, frame: &mut Frame, palette: Palette, area: Rect) {
        let block = Block::bordered()
            .border_type(BorderType::Rounded)
            .style(Style::new().fg(palette.text).bg(palette.panel))
            .border_style(Style::new().fg(palette.warning))
            .title(" Warnings ".fg(palette.warning).bold())
            .title_bottom(" ↑↓ scroll · F2 / Esc close ".fg(palette.muted));
        let inner = block.inner(area);
        let mut lines = Vec::new();
        if self.entries.is_empty() {
            lines.push(Line::raw("No active warnings").fg(palette.muted));
        }
        for (source, text) in &self.entries {
            if !lines.is_empty() {
                lines.push(Line::default());
            }
            lines.push(Line::raw(source).fg(palette.warning).bold());
            lines.extend(text.lines().map(|line| Line::raw(line).fg(palette.text)));
        }
        let paragraph = Paragraph::new(lines).wrap(Wrap { trim: false });
        let max_scroll = paragraph
            .line_count(inner.width)
            .saturating_sub(inner.height as usize);
        self.scroll = self.scroll.min(max_scroll.min(u16::MAX as usize) as u16);
        frame.render_widget(Clear, area);
        frame.render_widget(block, area);
        frame.render_widget(paragraph.scroll((self.scroll, 0)), inner);
    }
}
