//! Tool identity, execution outcome and local disclosure are independent of layout.
use serde_json::Value;

pub struct ApprovalDetails {
    pub question: &'static str,
    pub lines: Vec<String>,
}

impl Default for ApprovalDetails {
    fn default() -> Self {
        Self {
            question: "Would you like to allow this tool?",
            lines: Vec::new(),
        }
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum State {
    #[default]
    Pending,
    Approval,
    Complete,
    Failed,
    Stopped,
}

pub(super) struct Call {
    pub id: String,
    name: String,
    input: Value,
    output: Option<Value>,
    pub state: State,
}

impl Call {
    pub fn new(id: &str, name: &str, input: Value) -> Self {
        Self {
            id: id.into(),
            name: name.into(),
            input,
            output: None,
            state: State::Pending,
        }
    }

    pub fn exploration(&self) -> bool {
        matches!(
            self.name.as_str(),
            "read_file" | "list_files" | "search_text" | "read_output"
        )
    }

    pub fn complete(&mut self, status: &str, text: &str) {
        let output =
            serde_json::from_str::<Value>(text).unwrap_or_else(|_| Value::String(text.into()));
        self.state = if status != "success"
            || output["exitCode"].as_i64().is_some_and(|code| code != 0)
            || output.get("interrupted").is_some()
        {
            State::Failed
        } else {
            State::Complete
        };
        self.output = Some(output);
    }

    fn argument(&self, key: &str) -> &str {
        self.input[key].as_str().unwrap_or_default()
    }

    pub fn summary(&self) -> String {
        let path = self.input["path"].as_str().unwrap_or(".");
        let summary = match self.name.as_str() {
            "read_file" => {
                let mut summary = format!("Read {path}");
                if let Some(offset) = self.input["offset"].as_u64() {
                    summary.push_str(&format!(" · line {offset}"));
                }
                summary
            }
            "list_files" => format!("List {path}"),
            "search_text" => {
                format!("Search {} in {path}", self.argument("pattern"))
            }
            "read_output" => format!("Read output {}", self.argument("outputId")),
            "shell" => format!(
                "{} {}",
                if self.state == State::Complete {
                    "Ran"
                } else {
                    "Run"
                },
                self.argument("command")
            ),
            "edit_file" => format!(
                "{} {path}",
                if self.argument("old").is_empty() {
                    "Create"
                } else {
                    "Edit"
                }
            ),
            _ => self.name.clone(),
        };
        clean(&summary)
    }

    pub fn approval_details(&self) -> ApprovalDetails {
        match self.name.as_str() {
            "shell" => ApprovalDetails {
                question: "Would you like to run the following command?",
                lines: clean(self.argument("command"))
                    .split('\n')
                    .enumerate()
                    .map(|(index, line)| format!("{} {line}", if index == 0 { "$" } else { " " }))
                    .collect(),
            },
            "edit_file" => {
                let mut lines = vec![self.summary(), String::new()];
                lines.extend(self.details());
                ApprovalDetails {
                    question: "Would you like to make the following changes?",
                    lines,
                }
            }
            _ => ApprovalDetails {
                lines: vec![self.summary(), clean(&self.input.to_string())],
                ..ApprovalDetails::default()
            },
        }
    }

    fn suffix(&self) -> String {
        match self.state {
            State::Pending => " · pending".into(),
            State::Approval => " · awaiting approval".into(),
            State::Stopped => " · unfinished".into(),
            State::Failed => match self.output.as_ref().and_then(|v| v["exitCode"].as_i64()) {
                Some(code) => format!(" · exit {code}"),
                None => " · failed".into(),
            },
            State::Complete => String::new(),
        }
    }

    fn output_text(&self) -> String {
        let Some(output) = &self.output else {
            return String::new();
        };
        if let Some(text) = output.as_str() {
            return clean(text);
        }
        for field in ["output", "text"] {
            if let Some(text) = output[field].as_str() {
                return clean(text);
            }
        }
        if let Some(entries) = output["entries"].as_array() {
            return entries
                .iter()
                .filter_map(Value::as_str)
                .map(clean)
                .collect::<Vec<_>>()
                .join("\n");
        }
        if self.name == "edit_file" {
            return output["bytes"]
                .as_u64()
                .map(|bytes| format!("Wrote {bytes} bytes"))
                .unwrap_or_default();
        }
        clean(&serde_json::to_string_pretty(output).unwrap_or_default())
    }

    fn details(&self) -> Vec<String> {
        let mut lines = Vec::new();
        if self.name == "edit_file" {
            for line in clean(self.argument("old")).lines() {
                lines.push(format!("- {line}"));
            }
            for line in clean(self.argument("new")).lines() {
                lines.push(format!("+ {line}"));
            }
        } else if !matches!(
            self.name.as_str(),
            "shell" | "read_file" | "list_files" | "search_text" | "read_output"
        ) {
            lines.extend(
                serde_json::to_string_pretty(&self.input)
                    .unwrap_or_default()
                    .lines()
                    .map(clean),
            );
        }
        lines.extend(self.output_text().lines().map(str::to_owned));
        if let Some(output) = &self.output {
            if output["truncated"] == true || output["hasMore"] == true {
                lines.push("… additional output available through read_output / read_file".into());
            }
            if let Some(id) = output["outputId"].as_str() {
                lines.push(format!("Saved output · {id}"));
            }
            if let Some(reason) = output["interrupted"].as_str() {
                lines.push(format!("Interrupted · {}", clean(reason)));
            }
        }
        lines
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum Disclosure {
    #[default]
    Compact,
    Preview,
    Full,
}

impl Disclosure {
    pub(super) fn next(self) -> Self {
        match self {
            Self::Compact => Self::Preview,
            Self::Preview => Self::Full,
            Self::Full => Self::Compact,
        }
    }

    pub(super) fn expanded(self) -> bool {
        self != Self::Compact
    }
}

const PREVIEW_LINES: usize = 8;

#[derive(Default)]
pub(super) struct Activity {
    pub calls: Vec<Call>,
    pub disclosure: Disclosure,
}

impl Activity {
    pub fn exploration(&self) -> bool {
        self.calls.iter().all(Call::exploration)
    }

    pub fn failed(&self) -> bool {
        self.calls
            .iter()
            .any(|c| c.state == State::Failed || c.state == State::Stopped)
    }

    pub fn render(&self) -> (String, bool) {
        let mut lines = Vec::new();
        let mut revealable = false;
        if self.exploration() {
            let title = if self
                .calls
                .iter()
                .any(|c| matches!(c.state, State::Pending | State::Approval))
            {
                "Exploring"
            } else {
                "Explored"
            };
            lines.push(format!("• {title}"));
        }
        for (index, call) in self.calls.iter().enumerate() {
            let prefix = if !self.exploration() {
                "• "
            } else if index + 1 == self.calls.len() {
                "  └ "
            } else {
                "  ├ "
            };
            let summary = call.summary();
            let mut summary_lines = summary.lines();
            let first = summary_lines.next().unwrap_or_default();
            let more = if summary_lines.next().is_some() && self.disclosure == Disclosure::Compact {
                " …"
            } else {
                ""
            };
            lines.push(format!("{prefix}{first}{more}{}", call.suffix()));
            if self.disclosure != Disclosure::Compact {
                lines.extend(summary.lines().skip(1).map(|line| format!("    {line}")));
            }
            let details = call.details();
            revealable |= !details.is_empty() || summary.lines().count() > 1;
            let limit = if self.disclosure == Disclosure::Full {
                details.len()
            } else if self.disclosure == Disclosure::Preview {
                details.len().min(PREVIEW_LINES)
            } else if call.exploration() && call.state != State::Failed {
                0
            } else {
                3
            };
            let omitted = details.len().saturating_sub(limit);
            let tail_preview = self.disclosure == Disclosure::Compact && call.name == "shell";
            if tail_preview && omitted > 0 {
                lines.push(format!("    … +{omitted} lines"));
            }
            let start = if tail_preview { omitted } else { 0 };
            for line in details.iter().skip(start).take(limit) {
                lines.push(format!("    {line}"));
            }
            if omitted > 0 && !tail_preview && limit > 0 {
                let hint = match self.disclosure {
                    Disclosure::Compact => "Ctrl+O for preview",
                    Disclosure::Preview => "Ctrl+O for all",
                    Disclosure::Full => "",
                };
                lines.push(format!("    … +{omitted} lines · {hint}"));
            }
            if self.disclosure == Disclosure::Compact
                && call.exploration()
                && !details.is_empty()
                && limit == 0
            {
                lines.last_mut().unwrap().push_str(&format!(
                    " · {} {} · Ctrl+O for preview",
                    details.len(),
                    if details.len() == 1 { "line" } else { "lines" }
                ));
            }
        }
        (lines.join("\n"), revealable)
    }
}

fn clean(text: &str) -> String {
    strip_ansi_escapes::strip_str(text.replace('\t', "    "))
        .chars()
        .filter(|ch| !ch.is_control() || *ch == '\n')
        .collect::<String>()
}
