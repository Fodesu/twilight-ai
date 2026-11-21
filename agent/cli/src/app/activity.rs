use chrono::{DateTime, Datelike, Local};
use serde::Deserialize;

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct TurnActivity {
    pub turn_id: String,
    pub compact_id: String,
    pub started_at_unix_milli: i64,
    pub completed_at_unix_milli: Option<i64>,
    pub outcome: String,
    pub phase: String,
    pub tool_names: Vec<String>,
    pub step_id: String,
}

impl TurnActivity {
    pub fn elapsed_seconds(&self, now: i64) -> u64 {
        let end = self.completed_at_unix_milli.unwrap_or(now);
        end.saturating_sub(self.started_at_unix_milli).max(0) as u64 / 1000
    }

    pub fn completion(&self, now: i64) -> Option<String> {
        let duration = elapsed(self.elapsed_seconds(now));
        let completed =
            DateTime::from_timestamp_millis(self.completed_at_unix_milli?)?.with_timezone(&Local);
        let today = DateTime::from_timestamp_millis(now)?.with_timezone(&Local);
        let date = if completed.date_naive() == today.date_naive() {
            String::new()
        } else if completed.year() == today.year() {
            completed.format("%b %-d at ").to_string()
        } else {
            completed.format("%b %-d, %Y at ").to_string()
        };
        let label = match self.outcome.as_str() {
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

pub(crate) fn elapsed(seconds: u64) -> String {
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
