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
        let point = self.pointer?;
        self.regions
            .iter()
            .find(|region| region.body.contains(point))
            .map(|region| region.id.as_str())
    }

    pub fn target(&self) -> Option<&str> {
        self.hovered().or_else(|| {
            // Keyboard-only use targets the latest visible activity until a pointer is observed.
            self.pointer
                .is_none()
                .then(|| self.regions.last().map(|region| region.id.as_str()))
                .flatten()
        })
    }

    pub fn move_pointer(&mut self, point: Position) -> bool {
        let previous = self.hovered().map(str::to_owned);
        self.pointer = Some(point);
        previous.as_deref() != self.hovered()
    }

    pub fn control_at(&self, point: Position) -> Option<&str> {
        self.regions
            .iter()
            .find(|region| {
                region
                    .control
                    .is_some_and(|control| control.contains(point))
            })
            .map(|region| region.id.as_str())
    }
}
