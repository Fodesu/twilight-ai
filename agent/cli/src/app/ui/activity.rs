use crate::activity::{TurnActivity, elapsed};
use chrono::Utc;
use serde_json::Value;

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
        if turn.turn_id.is_empty() && turn.compact_id.is_empty() {
            return;
        }
        if turn.step_id != self.turn.step_id
            || turn.turn_id != self.turn.turn_id
            || turn.compact_id != self.turn.compact_id
        {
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

    pub fn tick(&mut self) -> bool {
        let second = if (!self.turn.turn_id.is_empty() || !self.turn.compact_id.is_empty())
            && !self.settled
        {
            Some(self.turn.elapsed_seconds(Utc::now().timestamp_millis()))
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
        if self.turn.turn_id.is_empty() && self.turn.compact_id.is_empty() {
            return None;
        }
        let duration = elapsed(self.turn.elapsed_seconds(now));
        if !self.settled {
            let phase = if reconnecting {
                "Reconnecting".into()
            } else if approval {
                "Waiting for approval".into()
            } else if self.turn.phase == "compacting" {
                "Compacting".into()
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
        None
    }
}
