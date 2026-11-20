use super::{MarkdownPalette, Palette, rgb};

// Catppuccin's TextMate colors, also used by Codex through two-face.
// https://github.com/SchweGELBin/catppuccin-bat-sub
pub(super) struct Flavor {
    base: u32,
    text: u32,
    subtext0: u32,
    surface2: u32,
    red: u32,
    peach: u32,
    yellow: u32,
    green: u32,
    sapphire: u32,
    lavender: u32,
    blue: u32,
    teal: u32,
    pink: u32,
    light: bool,
}

impl Flavor {
    pub(super) fn palette(&self) -> Palette {
        // Codex shades prompt surfaces by 4% black on light backgrounds and
        // 12% white on dark backgrounds. Apply selection tint to that surface.
        let panel = if self.light {
            blend(0x000000, self.base, 4)
        } else {
            blend(0xffffff, self.base, 12)
        };
        Palette {
            bg: rgb(self.base),
            panel: rgb(panel),
            text: rgb(self.text),
            muted: rgb(self.subtext0),
            border: rgb(self.surface2),
            accent: rgb(self.blue),
            success: rgb(self.green),
            warning: rgb(self.yellow),
            selection: rgb(blend(self.blue, panel, 20)),
            markdown: MarkdownPalette {
                headings: [
                    self.red,
                    self.peach,
                    self.yellow,
                    self.green,
                    self.sapphire,
                    self.lavender,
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

fn blend(foreground: u32, background: u32, percent: u32) -> u32 {
    let channel = |shift: u32| {
        let fg = (foreground >> shift) & 0xff;
        let bg = (background >> shift) & 0xff;
        (fg * percent + bg * (100 - percent)) / 100
    };
    (channel(16) << 16) | (channel(8) << 8) | channel(0)
}

pub(super) const MOCHA: Flavor = Flavor {
    base: 0x1e1e2e,
    text: 0xcdd6f4,
    subtext0: 0xa6adc8,
    surface2: 0x585b70,
    red: 0xf38ba8,
    peach: 0xfab387,
    yellow: 0xf9e2af,
    green: 0xa6e3a1,
    sapphire: 0x74c7ec,
    lavender: 0xb4befe,
    blue: 0x89b4fa,
    teal: 0x94e2d5,
    pink: 0xf5c2e7,
    light: false,
};

pub(super) const MACCHIATO: Flavor = Flavor {
    base: 0x24273a,
    text: 0xcad3f5,
    subtext0: 0xa5adcb,
    surface2: 0x5b6078,
    red: 0xed8796,
    peach: 0xf5a97f,
    yellow: 0xeed49f,
    green: 0xa6da95,
    sapphire: 0x7dc4e4,
    lavender: 0xb7bdf8,
    blue: 0x8aadf4,
    teal: 0x8bd5ca,
    pink: 0xf5bde6,
    light: false,
};

pub(super) const FRAPPE: Flavor = Flavor {
    base: 0x303446,
    text: 0xc6d0f5,
    subtext0: 0xa5adce,
    surface2: 0x626880,
    red: 0xe78284,
    peach: 0xef9f76,
    yellow: 0xe5c890,
    green: 0xa6d189,
    sapphire: 0x85c1dc,
    lavender: 0xbabbf1,
    blue: 0x8caaee,
    teal: 0x81c8be,
    pink: 0xf4b8e4,
    light: false,
};

pub(super) const LATTE: Flavor = Flavor {
    base: 0xeff1f5,
    text: 0x4c4f69,
    subtext0: 0x6c6f85,
    surface2: 0xacb0be,
    red: 0xd20f39,
    peach: 0xfe640b,
    yellow: 0xdf8e1d,
    green: 0x40a02b,
    sapphire: 0x209fb5,
    lavender: 0x7287fd,
    blue: 0x1e66f5,
    teal: 0x179299,
    pink: 0xea76cb,
    light: true,
};
