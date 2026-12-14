use super::*;

pub(super) fn apply(app: &mut App, value: Value) {
    if value["type"] == "progress" {
        let key = value["effect"].as_str().unwrap_or_default().to_owned();
        let step = value["stepId"].as_str().unwrap_or_default();
        if value["ownerKind"] != "turn"
            || step.is_empty()
            || !app.running
            || app.seen.contains(&format!("assistant/{step}"))
        {
            return;
        }
        let stamp = (
            value["generation"].as_u64().unwrap_or(0),
            value["sequence"].as_u64().unwrap_or(0),
        );
        if app
            .progress_sequences
            .get(&key)
            .is_some_and(|seen| *seen >= stamp)
        {
            return;
        }
        if app.progress_sequences.len() >= 512 && !app.progress_sequences.contains_key(&key) {
            app.progress_sequences.clear();
        }
        app.progress_sequences.insert(key.clone(), stamp);
        match value["kind"].as_str().unwrap_or_default() {
            "model_text_delta" => {
                app.activity.stream(step, false);
                app.transcript.stream_delta(
                    step,
                    &format!("{key}/{}", stamp.0),
                    value["payload"].as_str().unwrap_or_default(),
                );
            }
            "reset" => {
                app.activity.stream(step, true);
                app.transcript.reset_stream(step);
            }
            _ => {}
        }
        return;
    }
    if value["type"] != "snapshot" {
        return;
    }
    app.warn("connection", "");
    app.inbox.sync(&value["inbox"]);
    app.shells.sync(&value["backgroundShells"]);
    app.update_title(&value);
    if value["settings"].is_object() {
        app.settings = value["settings"].clone();
        if app.settings["model"]
            .as_str()
            .unwrap_or_default()
            .is_empty()
        {
            app.warn("provider", PROVIDER_WARNING);
        } else {
            app.warn("provider", "");
        }
    }
    for entry in value["entries"].as_array().into_iter().flatten() {
        let id = entry["id"].as_str().unwrap_or_default();
        let kind = entry["kind"].as_str().unwrap_or_default();
        if app.seen.insert(format!("{kind}/{id}")) {
            apply_entry(app, entry, kind, id);
        }
    }
    app.offset = value["nextOffset"].as_u64().unwrap_or(0) as usize;
    if value["hasMore"] != true {
        for compact in value["compactions"].as_array().into_iter().flatten() {
            let id = compact["id"].as_str().unwrap_or_default();
            if !id.is_empty()
                && let Some(status) = crate::transcript::CompactStatus::from_wire(
                    compact["status"].as_str().unwrap_or_default(),
                )
            {
                app.transcript
                    .compact(id, status, compact["text"].as_str().unwrap_or_default());
            }
        }
    }
    app.approvals = value["responses"].as_array().cloned().unwrap_or_default();
    app.approval_pane
        .sync(app.approvals.first(), &app.transcript);
    for approval in &app.approvals {
        app.transcript
            .tool_approval(approval["callId"].as_str().unwrap_or_default());
    }
    app.status = value["status"].as_str().unwrap_or("idle").to_owned();
    app.running = value["status"] == "running";
    let settled =
        matches!(value["status"].as_str(), Some("idle" | "error")) && value["hasMore"] != true;
    app.activity.sync(&value["activity"], settled);
    let error = value["error"].as_str().unwrap_or_default();
    if value["errorInHistory"] == true {
        app.warn("turn", "");
    } else {
        app.warn("turn", error);
        if !error.trim().is_empty() {
            app.warnings.open = true;
        }
    }
    if settled {
        app.transcript.discard_streams();
        app.transcript.finish_tools();
    }
    app.dirty = true;
}

fn apply_entry(app: &mut App, entry: &Value, kind: &str, id: &str) {
    let text = entry["text"].as_str().unwrap_or_default();
    if kind == "assistant"
        && let Some(tokens) = entry["usage"]["inputTokens"].as_u64()
    {
        app.context_tokens = Some(tokens);
    }
    let role = match kind {
        "input" => "you",
        "assistant" => "agent",
        "tool_result" => "tool",
        other => other,
    };
    if role == "you" {
        if app.history.is_empty() {
            app.title_preview = text
                .chars()
                .take(48)
                .map(|ch| if ch.is_control() { ' ' } else { ch })
                .collect();
        }
        let at_latest = app.history_index == app.history.len();
        app.history.push(text.to_owned());
        if at_latest {
            app.history_index = app.history.len();
        }
    }
    match kind {
        "assistant" => app.transcript.commit_stream(id, text),
        "turn_failed" => app.transcript.turn_failed(text),
        "turn_completed" => {
            if let Ok(activity) =
                serde_json::from_value::<crate::activity::TurnActivity>(entry["activity"].clone())
                && let Some(text) = activity.completion(chrono::Utc::now().timestamp_millis())
            {
                app.transcript.turn_completed(&text);
            }
        }
        "summary" => {
            let compact_id = entry["compactId"]
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| format!("summary/{id}"));
            app.transcript
                .compact(&compact_id, crate::transcript::CompactStatus::Applied, text);
        }
        "tool_result" => app.transcript.tool_result(
            entry["callId"].as_str().unwrap_or(id),
            entry["status"].as_str().unwrap_or("unknown"),
            text,
        ),
        _ if !text.is_empty() => app.transcript.append(role, text),
        _ => {}
    }
    for call in entry["calls"].as_array().into_iter().flatten() {
        app.transcript.tool_call(
            call["callId"]
                .as_str()
                .or_else(|| call["CallID"].as_str())
                .unwrap_or_default(),
            call["name"]
                .as_str()
                .or_else(|| call["Name"].as_str())
                .unwrap_or("tool"),
            call.get("input")
                .or_else(|| call.get("Input"))
                .cloned()
                .unwrap_or(serde_json::Value::Null),
        );
    }
}
