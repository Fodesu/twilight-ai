use crate::transcript::{ItemId, ItemRegion};
use ratatui::layout::Position;

/// Screen geometry is refreshed after every layout, scroll and streamed update.
#[derive(Default)]
pub(super) struct ItemInteraction {
    pub regions: Vec<ItemRegion>,
    pointer: Option<Position>,
}

impl ItemInteraction {
    pub fn hovered(&self) -> Option<&ItemId> {
        self.item_at(self.pointer?)
    }

    pub fn target(&self) -> Option<&ItemId> {
        self.hovered().or_else(|| {
            // Keyboard-only use targets the latest visible activity until a pointer is observed.
            self.pointer
                .is_none()
                .then(|| {
                    self.regions
                        .iter()
                        .rev()
                        .find(|region| region.expandable)
                        .map(|region| &region.id)
                })
                .flatten()
        })
    }

    pub fn move_pointer(&mut self, point: Position) {
        self.pointer = Some(point);
    }

    pub fn item_at(&self, point: Position) -> Option<&ItemId> {
        self.regions
            .iter()
            .find(|region| region.expandable && region.body.contains(point))
            .map(|region| &region.id)
    }
}
