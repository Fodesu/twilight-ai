use anyhow::{Context, Result};
use ratatui::style::{Color, Style};
use std::path::PathBuf;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Theme {
    #[default]
    Twilight,
    Catppuccin,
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
}

impl Theme {
    pub const ALL: [Self; 6] = [
        Self::Twilight,
        Self::Catppuccin,
        Self::TokyoNight,
        Self::Gruvbox,
        Self::Paper,
        Self::Terminal,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::Twilight => "twilight",
            Self::Catppuccin => "catppuccin",
            Self::TokyoNight => "tokyo-night",
            Self::Gruvbox => "gruvbox",
            Self::Paper => "paper",
            Self::Terminal => "terminal",
        }
    }
    pub fn description(self) -> &'static str {
        match self {
            Self::Twilight => "Ink blue · lavender accents",
            Self::Catppuccin => "Mocha · soft pastel colors",
            Self::TokyoNight => "Deep navy · electric blue",
            Self::Gruvbox => "Warm charcoal · amber",
            Self::Paper => "Light background · graphite",
            Self::Terminal => "Your terminal's ANSI palette",
        }
    }
    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|theme| theme.name() == name)
    }
    pub fn palette(self) -> Palette {
        let colors = match self {
            Self::Twilight => [
                0x11131d, 0x191c29, 0xe2e5f1, 0x939bb2, 0x373f58, 0xb6a0ff, 0x93d5bc, 0xf3cc8c,
                0x30344f,
            ],
            Self::Catppuccin => [
                0x1e1e2e, 0x242438, 0xcdd6f4, 0x9399b2, 0x45475a, 0xcba6f7, 0xa6e3a1, 0xf9e2af,
                0x45405e,
            ],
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
                };
            }
        };
        let rgb = |v| Color::Rgb((v >> 16) as u8, (v >> 8) as u8, v as u8);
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
        }
    }
    pub fn load() -> Self {
        let name = std::env::var("TWILIGHT_AGENT_THEME")
            .ok()
            .or_else(|| std::fs::read_to_string(preference_path()?).ok());
        name.as_deref()
            .and_then(|s| Self::parse(s.trim()))
            .unwrap_or_default()
    }
    pub fn save(self) -> Result<()> {
        let path = preference_path().context("could not find the user configuration directory")?;
        let parent = path
            .parent()
            .context("theme preference has no parent directory")?;
        std::fs::create_dir_all(parent)?;
        let temp = parent.join(format!(".theme-{}", std::process::id()));
        std::fs::write(&temp, self.name())?;
        std::fs::rename(temp, path)?;
        Ok(())
    }
}
impl Palette {
    pub fn base(self) -> Style {
        Style::new().fg(self.text).bg(self.bg)
    }
    pub fn role(self, role: &str) -> Color {
        match role {
            "you" => self.accent,
            "agent" => self.success,
            "approval" => self.warning,
            _ => self.muted,
        }
    }
}
fn preference_path() -> Option<PathBuf> {
    if let Some(path) = std::env::var_os("TWILIGHT_AGENT_UI_CONFIG") {
        return Some(PathBuf::from(path).join("theme"));
    }
    let root = if cfg!(target_os = "macos") {
        PathBuf::from(std::env::var_os("HOME")?).join("Library/Application Support")
    } else {
        std::env::var_os("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .or_else(|| std::env::var_os("HOME").map(|v| PathBuf::from(v).join(".config")))?
    };
    Some(root.join("twilight/agent-ui/theme"))
}
