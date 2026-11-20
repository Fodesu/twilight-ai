use chrono::{DateTime, Datelike, Local, Utc};
use serde::Deserialize;
use serde_json::Value;

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct TurnActivity {
    turn_id: String,
    started_at_unix_milli: i64,
    completed_at_unix_milli: Option<i64>,
    outcome: String,
    phase: String,
    tool_names: Vec<String>,
    step_id: String,
}

/// Turn lifetime comes from durable facts. Streaming state is a transient hint
/// and never replaces the recorded start or completion time.
#[derive(Default)]
pub(super) struct Activity {
    turn: TurnActivity,
    streaming_step: String,
    settled: bool,
    last_second: Option<u64>,
}

impl Activity {
    pub fn sync(&mut self, value: &Value, settled: bool) {
        let Ok(turn) = serde_json::from_value::<TurnActivity>(value.clone()) else {
            return;
        };
        if turn.turn_id.is_empty() {
            return;
        }
        if turn.step_id != self.turn.step_id || turn.turn_id != self.turn.turn_id {
            self.streaming_step.clear();
        }
        self.turn = turn;
        self.settled = settled && self.turn.completed_at_unix_milli.is_some();
    }

    pub fn stream(&mut self, step: &str, reset: bool) {
        if reset {
            self.streaming_step.clear();
        } else if self.streaming_step != step {
            self.streaming_step = step.to_owned();
        }
    }

    fn elapsed_seconds(&self, now: i64) -> u64 {
        let end = self.turn.completed_at_unix_milli.unwrap_or(now);
        end.saturating_sub(self.turn.started_at_unix_milli).max(0) as u64 / 1000
    }

    pub fn tick(&mut self) -> bool {
        let second = if !self.turn.turn_id.is_empty() && !self.settled {
            Some(self.elapsed_seconds(Utc::now().timestamp_millis()))
        } else {
            None
        };
        let changed = second != self.last_second;
        self.last_second = second;
        changed
    }

    pub fn content(&self, approval: bool, reconnecting: bool) -> Option<String> {
        self.content_at(Utc::now().timestamp_millis(), approval, reconnecting)
    }

    pub fn content_at(&self, now: i64, approval: bool, reconnecting: bool) -> Option<String> {
        if self.turn.turn_id.is_empty() {
            return None;
        }
        let duration = elapsed(self.elapsed_seconds(now));
        if !self.settled {
            let phase = if reconnecting {
                "Reconnecting".into()
            } else if approval {
                "Waiting for approval".into()
            } else if !self.streaming_step.is_empty() && self.streaming_step == self.turn.step_id {
                "Generating response".into()
            } else if self.turn.phase == "tools" {
                format!("Running {}", self.turn.tool_names.join(", "))
            } else if self.turn.phase.is_empty() {
                "Finishing".into()
            } else {
                "Thinking".into()
            };
            return Some(format!("Working ({duration} • {phase})"));
        }
        let completed = DateTime::from_timestamp_millis(self.turn.completed_at_unix_milli?)?
            .with_timezone(&Local);
        let today = DateTime::from_timestamp_millis(now)?.with_timezone(&Local);
        let date = if completed.date_naive() == today.date_naive() {
            String::new()
        } else if completed.year() == today.year() {
            completed.format("%b %-d at ").to_string()
        } else {
            completed.format("%b %-d, %Y at ").to_string()
        };
        let label = match self.turn.outcome.as_str() {
            "stopped" => "Stopped after",
            "failed" => "Failed after",
            _ => "Worked for",
        };
        Some(format!(
            "{label} {duration} • {date}{}",
            completed.format("%-I:%M %p")
        ))
    }
}

fn elapsed(seconds: u64) -> String {
    match seconds {
        0..60 => format!("{seconds}s"),
        60..3600 => format!("{}m {}s", seconds / 60, seconds % 60),
        _ => format!(
            "{}h {}m {}s",
            seconds / 3600,
            seconds / 60 % 60,
            seconds % 60
        ),
    }
}
