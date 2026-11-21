use super::markdown::Markdown;
use ratatui::text::Line;
use std::time::{Duration, Instant};

#[derive(Default)]
pub(super) struct Spinner {
    frame: usize,
    updated: Option<Instant>,
}

impl Spinner {
    const FRAMES: [&'static str; 10] = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];
    const INTERVAL: Duration = Duration::from_millis(80);

    pub fn symbol(&self) -> &'static str {
        Self::FRAMES[self.frame]
    }

    pub fn tick(&mut self, now: Instant) -> bool {
        let previous = self.updated.get_or_insert(now);
        let steps =
            now.saturating_duration_since(*previous).as_millis() / Self::INTERVAL.as_millis();
        if steps == 0 {
            return false;
        }
        self.frame =
            (self.frame + (steps % Self::FRAMES.len() as u128) as usize) % Self::FRAMES.len();
        *previous = now;
        true
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum CompactStatus {
    Pending,
    Applied,
    Failed,
    Stale,
}

impl CompactStatus {
    pub fn from_wire(status: &str) -> Option<Self> {
        match status {
            "pending" => Some(Self::Pending),
            "applied" => Some(Self::Applied),
            "failed" => Some(Self::Failed),
            "stale" => Some(Self::Stale),
            _ => None,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Pending => "Compacting",
            Self::Applied => "Compacted",
            Self::Failed => "Compact failed",
            Self::Stale => "Compact skipped",
        }
    }
}

pub(super) struct Compaction {
    pub id: String,
    pub status: CompactStatus,
    pub expanded: bool,
    text: String,
    rendered: Option<Vec<Line<'static>>>,
}

impl Compaction {
    pub fn new(id: &str, status: CompactStatus, text: &str) -> Self {
        Self {
            id: id.to_owned(),
            status,
            expanded: false,
            text: text.to_owned(),
            rendered: None,
        }
    }

    pub fn update(&mut self, status: CompactStatus, text: &str) -> bool {
        if self.status == status && self.text == text {
            return false;
        }
        self.status = status;
        self.text = text.to_owned();
        self.rendered = None;
        true
    }

    pub fn revealable(&self) -> bool {
        self.status != CompactStatus::Pending && !self.text.is_empty()
    }

    pub fn render(&mut self) -> Vec<Line<'static>> {
        let hint = if !self.revealable() {
            ""
        } else if self.expanded {
            " · click to collapse"
        } else {
            " · click to expand"
        };
        let mut lines = vec![Line::raw(format!("{}{hint}", self.status.label()))];
        if self.expanded && self.revealable() {
            lines.push(Line::default());
            if self.status == CompactStatus::Applied {
                lines.push(Line::raw("Summary"));
                lines.push(Line::default());
            }
            lines.extend(
                self.rendered
                    .get_or_insert_with(|| {
                        let mut markdown = Markdown::default();
                        markdown.append(&self.text);
                        markdown.finish();
                        let mut rendered = Vec::new();
                        markdown.update(&mut rendered);
                        rendered
                    })
                    .iter()
                    .cloned(),
            );
        }
        lines
    }
}
