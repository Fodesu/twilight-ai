use crate::transcript::ToolRegion;
use ratatui::layout::Position;

/// Screen geometry is refreshed after every layout, scroll and streamed update.
#[derive(Default)]
pub(super) struct ToolInteraction {
    pub regions: Vec<ToolRegion>,
    pointer: Option<Position>,
}

impl ToolInteraction {
    pub fn hovered(&self) -> Option<&str> {
        self.tool_at(self.pointer?)
    }

    pub fn target(&self) -> Option<&str> {
        self.hovered().or_else(|| {
            // Keyboard-only use targets the latest visible activity until a pointer is observed.
            self.pointer
                .is_none()
                .then(|| {
                    self.regions
                        .iter()
                        .rev()
                        .find(|region| region.expandable)
                        .map(|region| region.id.as_str())
                })
                .flatten()
        })
    }

    pub fn move_pointer(&mut self, point: Position) -> bool {
        let previous = self.hovered().map(str::to_owned);
        self.pointer = Some(point);
        previous.as_deref() != self.hovered()
    }

    pub fn tool_at(&self, point: Position) -> Option<&str> {
        self.regions
            .iter()
            .find(|region| region.expandable && region.body.contains(point))
            .map(|region| region.id.as_str())
    }
}
