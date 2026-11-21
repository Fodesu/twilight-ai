use ratatui::style::{Color, Style};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

mod catppuccin;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum Theme {
    #[default]
    Twilight,
    Catppuccin,
    CatppuccinMacchiato,
    CatppuccinFrappe,
    CatppuccinLatte,
    TokyoNight,
    Gruvbox,
    Paper,
    Terminal,
}

#[derive(Clone, Copy)]
pub struct Palette {
    pub bg: Color,
    pub panel: Color,
    pub text: Color,
    pub muted: Color,
    pub border: Color,
    pub accent: Color,
    pub success: Color,
    pub warning: Color,
    pub selection: Color,
    pub selection_text: Color,
    pub markdown: MarkdownPalette,
}

#[derive(Clone, Copy)]
pub struct MarkdownPalette {
    pub headings: [Color; 6],
    pub inline_code: Color,
    pub link: Color,
    pub emphasis: Color,
    pub list_marker: Color,
    pub quote: Color,
}

impl Theme {
    pub const ALL: [Self; 9] = [
        Self::Twilight,
        Self::Catppuccin,
        Self::CatppuccinMacchiato,
        Self::CatppuccinFrappe,
        Self::CatppuccinLatte,
        Self::TokyoNight,
        Self::Gruvbox,
        Self::Paper,
        Self::Terminal,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::Twilight => "twilight",
            Self::Catppuccin => "catppuccin-mocha",
            Self::CatppuccinMacchiato => "catppuccin-macchiato",
            Self::CatppuccinFrappe => "catppuccin-frappe",
            Self::CatppuccinLatte => "catppuccin-latte",
            Self::TokyoNight => "tokyo-night",
            Self::Gruvbox => "gruvbox",
            Self::Paper => "paper",
            Self::Terminal => "terminal",
        }
    }
    pub fn description(self) -> &'static str {
        match self {
            Self::Twilight => "Ink blue · lavender accents",
            Self::Catppuccin => "Catppuccin Mocha · dark",
            Self::CatppuccinMacchiato => "Catppuccin Macchiato · dark",
            Self::CatppuccinFrappe => "Catppuccin Frappé · dark",
            Self::CatppuccinLatte => "Catppuccin Latte · light",
            Self::TokyoNight => "Deep navy · electric blue",
            Self::Gruvbox => "Warm charcoal · amber",
            Self::Paper => "Light background · graphite",
            Self::Terminal => "Your terminal's ANSI palette",
        }
    }
    pub fn parse(name: &str) -> Option<Self> {
        if matches!(name, "catpp" | "catppuccin") {
            return Some(Self::Catppuccin);
        }
        Self::ALL.into_iter().find(|theme| theme.name() == name)
    }
    pub fn palette(self) -> Palette {
        let colors = match self {
            Self::Twilight => [
                0x11131d, 0x191c29, 0xe2e5f1, 0x939bb2, 0x373f58, 0xb6a0ff, 0x93d5bc, 0xf3cc8c,
                0x30344f,
            ],
            Self::Catppuccin => return catppuccin::MOCHA.palette(),
            Self::CatppuccinMacchiato => return catppuccin::MACCHIATO.palette(),
            Self::CatppuccinFrappe => return catppuccin::FRAPPE.palette(),
            Self::CatppuccinLatte => return catppuccin::LATTE.palette(),
            Self::TokyoNight => [
                0x1a1b26, 0x202231, 0xc0caf5, 0x9aa5ce, 0x414868, 0x7aa2f7, 0x9ece6a, 0xe0af68,
                0x2c3553,
            ],
            Self::Gruvbox => [
                0x282828, 0x32302f, 0xebdbb2, 0xbdae93, 0x665c54, 0xfabd2f, 0xb8bb26, 0xfe8019,
                0x504945,
            ],
            Self::Paper => [
                0xf5f2eb, 0xebe7de, 0x343b48, 0x656b76, 0xb4b0a8, 0x6546a3, 0x276952, 0x8c5718,
                0xdcd3ed,
            ],
            Self::Terminal => {
                return Palette {
                    bg: Color::Reset,
                    panel: Color::Reset,
                    text: Color::Reset,
                    muted: Color::Gray,
                    border: Color::DarkGray,
                    accent: Color::Cyan,
                    success: Color::Green,
                    warning: Color::Yellow,
                    selection: Color::DarkGray,
                    selection_text: Color::Reset,
                    markdown: MarkdownPalette {
                        headings: [Color::Cyan; 6],
                        inline_code: Color::Cyan,
                        link: Color::Cyan,
                        emphasis: Color::Reset,
                        list_marker: Color::Cyan,
                        quote: Color::Gray,
                    },
                };
            }
        };
        Palette {
            bg: rgb(colors[0]),
            panel: rgb(colors[1]),
            text: rgb(colors[2]),
            muted: rgb(colors[3]),
            border: rgb(colors[4]),
            accent: rgb(colors[5]),
            success: rgb(colors[6]),
            warning: rgb(colors[7]),
            selection: rgb(colors[8]),
            selection_text: rgb(colors[2]),
            markdown: MarkdownPalette {
                headings: [rgb(colors[5]); 6],
                inline_code: rgb(colors[5]),
                link: rgb(colors[5]),
                emphasis: rgb(colors[2]),
                list_marker: rgb(colors[5]),
                quote: rgb(colors[3]),
            },
        }
    }

    pub fn palette_for_terminal(self, background: Option<(u8, u8, u8)>) -> Palette {
        let mut palette = self.palette();
        let Some((red, green, blue)) = background else {
            return palette;
        };
        if !matches!(
            self,
            Self::Catppuccin
                | Self::CatppuccinMacchiato
                | Self::CatppuccinFrappe
                | Self::CatppuccinLatte
        ) {
            return palette;
        }
        let light =
            0.299 * f32::from(red) + 0.587 * f32::from(green) + 0.114 * f32::from(blue) > 128.0;
        let (overlay, alpha) = if light {
            ((0.0, 0.0, 0.0), 0.04)
        } else {
            ((255.0, 255.0, 255.0), 0.12)
        };
        let channel = |background: u8, foreground: f32| {
            (foreground * alpha + f32::from(background) * (1.0 - alpha)) as u8
        };
        palette.panel = rgb((u32::from(channel(red, overlay.0)) << 16)
            | (u32::from(channel(green, overlay.1)) << 8)
            | u32::from(channel(blue, overlay.2)));
        palette
    }
    pub fn load() -> Self {
        let name = std::env::var("TWILIGHT_AGENT_THEME")
            .ok()
            .or_else(|| std::fs::read_to_string(preference_path()?).ok());
        name.as_deref()
            .and_then(|s| Self::parse(s.trim()))
            .unwrap_or_default()
    }
}

impl TryFrom<String> for Theme {
    type Error = String;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value).ok_or_else(|| format!("unknown theme {value:?}"))
    }
}

impl From<Theme> for String {
    fn from(theme: Theme) -> Self {
        theme.name().into()
    }
}

const fn rgb(value: u32) -> Color {
    Color::Rgb((value >> 16) as u8, (value >> 8) as u8, value as u8)
}

impl Palette {
    pub fn base(self) -> Style {
        Style::new().fg(self.text).bg(self.bg)
    }
    pub fn input(self) -> Style {
        Style::new().fg(self.text).bg(self.panel)
    }
    pub fn role(self, role: &str) -> Color {
        match role {
            "approval" => self.warning,
            _ => self.muted,
        }
    }
}
fn preference_path() -> Option<PathBuf> {
    if let Some(path) = std::env::var_os("TWILIGHT_AGENT_UI_CONFIG") {
        return Some(PathBuf::from(path).join("theme"));
    }
    Some(crate::config::default_directory().ok()?.join("theme"))
}

#[cfg(test)]
mod tests {
    use super::Theme;
    use ratatui::style::Color;

    #[test]
    fn catppuccin_surfaces_follow_dark_and_light_terminal_backgrounds() {
        let dark = Theme::Catppuccin.palette_for_terminal(Some((30, 30, 46)));
        assert_eq!(dark.panel, Color::Rgb(57, 57, 71));

        let light = Theme::CatppuccinLatte.palette_for_terminal(Some((239, 241, 245)));
        assert_eq!(light.panel, Color::Rgb(229, 231, 235));
    }
}
