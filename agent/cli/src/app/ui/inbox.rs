use crate::theme::Palette;
use ratatui::{
    Frame,
    layout::Rect,
    style::Stylize,
    text::{Line, Span},
    widgets::Paragraph,
};
use serde::Deserialize;
use serde_json::Value;

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum RequestKind {
    Message,
    Compact,
}

#[derive(Deserialize)]
struct Item {
    kind: RequestKind,
    #[serde(default)]
    text: String,
}

/// A snapshot of requests waiting for execution, independent of chat history.
#[derive(Default, Deserialize)]
pub(super) struct Inbox {
    items: Vec<Item>,
    total: usize,
}

impl Inbox {
    pub fn sync(&mut self, value: &Value) {
        *self = serde_json::from_value(value.clone()).unwrap_or_default();
    }

    pub fn desired_height(&self, screen_height: u16) -> u16 {
        if self.items.is_empty() {
            return 0;
        }
        // Keep the composer and transcript usable on short terminals.
        (self.total.min(4) as u16 + 1).min(screen_height.saturating_sub(9))
    }

    pub fn draw(&self, frame: &mut Frame, area: Rect, palette: Palette) {
        if area.is_empty() || self.items.is_empty() {
            return;
        }
        let mut lines =
            vec![Line::from(format!("Inbox · {} queued", self.total)).fg(palette.muted)];
        let available = area.height.saturating_sub(1) as usize;
        let visible = if self.total > available {
            available.saturating_sub(1)
        } else {
            available
        };
        for item in self.items.iter().take(visible) {
            let text = match item.kind {
                RequestKind::Compact => "/compact",
                RequestKind::Message => &item.text,
            };
            lines.push(Line::from(vec![
                Span::raw("› ").fg(palette.muted),
                Span::raw(text).fg(palette.text),
            ]));
        }
        if available > 0 && self.total > visible {
            lines.push(Line::from(format!("  +{} more", self.total - visible)).fg(palette.muted));
        }
        frame.render_widget(Paragraph::new(lines), area);
    }
}
