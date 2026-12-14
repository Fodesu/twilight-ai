use crate::{theme::Theme, ui::TuiConfig};

mod settings;
use nucleo_matcher::{
    Matcher, Utf32Str,
    pattern::{CaseMatching, Normalization, Pattern},
};
use serde_json::Value;
pub use settings::Setting;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Menu {
    Commands,
    Models,
    Effort,
    Themes,
    Sessions,
    Settings,
    PermissionModes,
    SettingValues(Setting),
}

pub struct Choice {
    pub value: String,
    pub label: String,
    pub detail: String,
    pub current: bool,
}
pub struct Command {
    pub name: &'static str,
    pub hint: &'static str,
    pub arguments: bool,
}
pub const COMMANDS: &[Command] = &[
    Command {
        name: "model",
        hint: "Choose a provider model",
        arguments: true,
    },
    Command {
        name: "effort",
        hint: "Set reasoning effort for the next turn",
        arguments: true,
    },
    Command {
        name: "theme",
        hint: "Preview and switch color themes",
        arguments: true,
    },
    Command {
        name: "settings",
        hint: "Configure theme and interface settings",
        arguments: true,
    },
    Command {
        name: "mode",
        hint: "Choose tool access and approval behavior",
        arguments: true,
    },
    Command {
        name: "title",
        hint: "Generate a session title, or rename with /title TEXT",
        arguments: true,
    },
    Command {
        name: "status",
        hint: "Show current model, session, location, and context usage",
        arguments: false,
    },
    Command {
        name: "new",
        hint: "Start a conversation",
        arguments: false,
    },
    Command {
        name: "sessions",
        hint: "List saved conversations",
        arguments: false,
    },
    Command {
        name: "resume",
        hint: "Search and resume a saved conversation",
        arguments: true,
    },
    Command {
        name: "queue",
        hint: "Send input to the next turn",
        arguments: true,
    },
    Command {
        name: "cancel",
        hint: "Cancel active work and queued input",
        arguments: false,
    },
    Command {
        name: "compact",
        hint: "Summarize the current context for continuation",
        arguments: false,
    },
    Command {
        name: "help",
        hint: "Show keyboard shortcuts",
        arguments: false,
    },
    Command {
        name: "quit",
        hint: "Exit the terminal client",
        arguments: false,
    },
];

#[derive(Default)]
pub struct Search {
    matcher: Matcher,
    buffer: Vec<char>,
}

impl Search {
    fn fuzzy_choices(&mut self, items: Vec<Choice>, query: &str) -> Vec<Choice> {
        if query.is_empty() {
            return items;
        }
        let pattern = Pattern::parse(query, CaseMatching::Ignore, Normalization::Smart);
        let mut matched = items
            .into_iter()
            .filter_map(|item| {
                let score = pattern
                    .score(
                        Utf32Str::new(&item.value, &mut self.buffer),
                        &mut self.matcher,
                    )
                    .map(|score| (true, score))
                    .or_else(|| {
                        pattern
                            .score(
                                Utf32Str::new(&item.label, &mut self.buffer),
                                &mut self.matcher,
                            )
                            .map(|score| (false, score))
                    })
                    .or_else(|| {
                        pattern
                            .score(
                                Utf32Str::new(&item.detail, &mut self.buffer),
                                &mut self.matcher,
                            )
                            .map(|score| (false, score))
                    })?;
                Some((score, item))
            })
            .collect::<Vec<_>>();
        matched.sort_by_key(|(score, _)| std::cmp::Reverse(*score));
        matched.into_iter().map(|(_, item)| item).collect()
    }

    pub fn sessions(&mut self, sessions: &[Value], query: &str, current: &str) -> Vec<Choice> {
        self.fuzzy_choices(
            sessions
                .iter()
                .map(|session| {
                    let id = session["sessionId"].as_str().unwrap_or_default();
                    let title = session["title"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .unwrap_or("Untitled session");
                    Choice {
                        value: id.into(),
                        label: title.into(),
                        detail: id.into(),
                        current: id == current,
                    }
                })
                .collect(),
            query.trim(),
        )
    }

    pub fn choices(
        &mut self,
        text: &str,
        models: &[Value],
        settings: &Value,
        theme: Theme,
        config: TuiConfig,
    ) -> Option<(Menu, Vec<Choice>)> {
        if text.contains('\n') {
            return None;
        }
        let command = text.strip_prefix('/')?;
        let Some((name, query)) = command.split_once(' ') else {
            return Some((
                Menu::Commands,
                self.fuzzy_choices(
                    COMMANDS
                        .iter()
                        .map(|c| Choice {
                            value: c.name.into(),
                            label: format!("/{}", c.name),
                            detail: c.hint.into(),
                            current: false,
                        })
                        .collect(),
                    command,
                ),
            ));
        };
        let argument = query.trim();
        let (menu, items) = match name {
            "settings" => {
                if let Some((key, query)) = query.split_once(' ') {
                    let setting = Setting::parse(key)?;
                    return Some((
                        Menu::SettingValues(setting),
                        self.fuzzy_choices(setting.choices(theme, config), query.trim()),
                    ));
                }
                (Menu::Settings, Setting::items(theme, config))
            }
            "theme" => (
                Menu::Themes,
                Theme::ALL
                    .into_iter()
                    .map(|t| Choice {
                        value: t.name().into(),
                        label: t.name().into(),
                        detail: t.description().into(),
                        current: t == theme,
                    })
                    .collect::<Vec<_>>(),
            ),
            "model" => (
                Menu::Models,
                models
                    .iter()
                    .map(|m| {
                        let id = m["id"].as_str().unwrap_or_default();
                        Choice {
                            value: id.into(),
                            label: id.into(),
                            detail: m["name"].as_str().unwrap_or_default().into(),
                            current: settings["model"] == id,
                        }
                    })
                    .collect(),
            ),
            "mode" => (
                Menu::PermissionModes,
                [
                    (
                        "read_only",
                        "Read Only",
                        "Inspect and search only · edits and shell commands are blocked",
                    ),
                    (
                        "ask_for_approval",
                        "Ask for Approval",
                        "Ask before every file edit or shell command",
                    ),
                    (
                        "approve_for_me",
                        "Approve for me",
                        "Auto-approve workspace edits · ask before shell commands",
                    ),
                    (
                        "full_access",
                        "Full Access",
                        "Auto-approve edits and shell · shell uses daemon user permissions",
                    ),
                ]
                .into_iter()
                .map(|(value, label, detail)| Choice {
                    value: value.into(),
                    label: label.into(),
                    detail: detail.into(),
                    current: settings["permissionMode"] == value,
                })
                .collect(),
            ),
            "effort" => (
                Menu::Effort,
                [
                    ("default", "Use the provider's default reasoning settings"),
                    ("none", "Disable reasoning when supported by the model"),
                    ("minimal", "Minimal reasoning"),
                    ("low", "Lower reasoning effort"),
                    ("medium", "Balanced reasoning effort"),
                    ("high", "Higher reasoning effort"),
                    ("xhigh", "Extra-high reasoning effort"),
                    ("max", "Maximum reasoning effort"),
                ]
                .into_iter()
                .map(|(level, detail)| Choice {
                    value: level.into(),
                    label: level.into(),
                    detail: detail.into(),
                    current: settings["effort"].as_str().unwrap_or_default()
                        == if level == "default" { "" } else { level },
                })
                .collect(),
            ),
            _ => return None,
        };
        let mut items = self.fuzzy_choices(items, argument);
        if menu == Menu::Models
            && !argument.is_empty()
            && !models.iter().any(|m| m["id"].as_str() == Some(argument))
        {
            items.push(Choice {
                value: argument.into(),
                label: argument.into(),
                detail: "Use this model ID".into(),
                current: false,
            });
        }
        Some((menu, items))
    }
}
