use super::{MarkdownPalette, Palette, rgb};

// Catppuccin's TextMate colors, also used by Codex through two-face.
// https://github.com/SchweGELBin/catppuccin-bat-sub
pub(super) struct Flavor {
    panel: u32,
    subtext0: u32,
    surface2: u32,
    red: u32,
    peach: u32,
    yellow: u32,
    green: u32,
    blue: u32,
    teal: u32,
    pink: u32,
    light: bool,
}

impl Flavor {
    pub(super) fn palette(&self) -> Palette {
        // The terminal owns the canvas while Catppuccin surfaces retain their
        // flavor-specific prompt and user-message fills.
        Palette {
            bg: ratatui::style::Color::Reset,
            panel: rgb(self.panel),
            text: ratatui::style::Color::Reset,
            muted: rgb(self.subtext0),
            border: rgb(self.surface2),
            accent: rgb(if self.light { 0x1c64c8 } else { 0x63a8f8 }),
            success: rgb(self.green),
            warning: rgb(self.yellow),
            selection: rgb(if self.light { 0xa4cdfb } else { 0x63a8f8 }),
            selection_text: rgb(0x00002e),
            markdown: MarkdownPalette {
                headings: [
                    self.red,
                    self.peach,
                    self.yellow,
                    self.yellow,
                    self.yellow,
                    self.yellow,
                ]
                .map(rgb),
                inline_code: rgb(self.green),
                link: rgb(self.blue),
                emphasis: rgb(self.red),
                list_marker: rgb(self.teal),
                quote: rgb(self.pink),
            },
        }
    }
}

pub(super) const MOCHA: Flavor = Flavor {
    panel: 0x393947,
    subtext0: 0xa6adc8,
    surface2: 0x585b70,
    red: 0xf38ba8,
    peach: 0xfab387,
    yellow: 0xf9e2af,
    green: 0xa6e3a1,
    blue: 0x89b4fa,
    teal: 0x94e2d5,
    pink: 0xf5c2e7,
    light: false,
};

pub(super) const MACCHIATO: Flavor = Flavor {
    panel: 0x3e4051,
    subtext0: 0xa5adcb,
    surface2: 0x5b6078,
    red: 0xed8796,
    peach: 0xf5a97f,
    yellow: 0xeed49f,
    green: 0xa6da95,
    blue: 0x8aadf4,
    teal: 0x8bd5ca,
    pink: 0xf5bde6,
    light: false,
};

pub(super) const FRAPPE: Flavor = Flavor {
    panel: 0x484c5c,
    subtext0: 0xa5adce,
    surface2: 0x626880,
    red: 0xe78284,
    peach: 0xef9f76,
    yellow: 0xe5c890,
    green: 0xa6d189,
    blue: 0x8caaee,
    teal: 0x81c8be,
    pink: 0xf4b8e4,
    light: false,
};

pub(super) const LATTE: Flavor = Flavor {
    panel: 0xe5e7eb,
    subtext0: 0x6c6f85,
    surface2: 0xacb0be,
    red: 0xd20f39,
    peach: 0xfe640b,
    yellow: 0xdf8e1d,
    green: 0x40a02b,
    blue: 0x1e66f5,
    teal: 0x179299,
    pink: 0xea76cb,
    light: true,
};
