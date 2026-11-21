use super::Choice;
use crate::{
    theme::Theme,
    ui::{MouseMode, StartupSession, StatusPosition, TuiConfig},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Setting {
    Theme,
    StatusPosition,
    MouseMode,
    CopyOnSelect,
    StartupSession,
}

impl Setting {
    const ALL: [Self; 5] = [
        Self::Theme,
        Self::StatusPosition,
        Self::MouseMode,
        Self::CopyOnSelect,
        Self::StartupSession,
    ];

    pub fn key(self) -> &'static str {
        match self {
            Self::Theme => "theme",
            Self::StatusPosition => "status_position",
            Self::MouseMode => "mouse_mode",
            Self::CopyOnSelect => "copy_on_select",
            Self::StartupSession => "startup_session",
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Theme => "Theme",
            Self::StatusPosition => "Status position",
            Self::MouseMode => "Mouse selection",
            Self::CopyOnSelect => "Copy on selection",
            Self::StartupSession => "Startup session",
        }
    }

    pub fn parse(key: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|setting| setting.key() == key)
    }

    fn current(self, theme: Theme, config: TuiConfig) -> &'static str {
        match self {
            Self::Theme => theme.name(),
            Self::StatusPosition => match config.status_position {
                StatusPosition::Top => "top",
                StatusPosition::Bottom => "bottom",
            },
            Self::MouseMode => match config.mouse_mode {
                MouseMode::App => "app",
                MouseMode::Native => "native",
            },
            Self::CopyOnSelect => {
                if config.copy_on_select {
                    "on"
                } else {
                    "off"
                }
            }
            Self::StartupSession => match config.startup_session {
                StartupSession::New => "new",
                StartupSession::ResumeLatest => "resume_latest",
            },
        }
    }

    pub fn items(theme: Theme, config: TuiConfig) -> Vec<Choice> {
        Self::ALL
            .into_iter()
            .map(|setting| Choice {
                value: setting.key().into(),
                label: setting.label().into(),
                detail: setting.current(theme, config).into(),
                current: false,
            })
            .collect()
    }

    pub fn choices(self, theme: Theme, config: TuiConfig) -> Vec<Choice> {
        if self == Self::Theme {
            return Theme::ALL
                .into_iter()
                .map(|option| Choice {
                    value: option.name().into(),
                    label: option.name().into(),
                    detail: option.description().into(),
                    current: option == theme,
                })
                .collect();
        }
        let options = match self {
            Self::StatusPosition => [("top", "Above history"), ("bottom", "Below the composer")],
            Self::MouseMode => [
                ("app", "Drag to select · Ctrl+C copy · clickable tools"),
                ("native", "Terminal selection and clipboard shortcuts"),
            ],
            Self::CopyOnSelect => [
                ("on", "Copy when dragging ends"),
                ("off", "Press Ctrl+C to copy"),
            ],
            Self::StartupSession => [
                ("new", "Create a fresh session on startup"),
                ("resume_latest", "Resume the most recently created session"),
            ],
            Self::Theme => unreachable!(),
        };
        options
            .into_iter()
            .map(|(value, detail)| Choice {
                value: value.into(),
                label: value.into(),
                detail: detail.into(),
                current: value == self.current(theme, config),
            })
            .collect()
    }
}
