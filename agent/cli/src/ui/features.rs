use super::*;
use ratatui::{Terminal, backend::TestBackend, style::Color};

fn render(app: &mut App, width: u16, height: u16) -> String {
    let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
    terminal
        .draw(|frame| view::draw(frame, app, "fixture-session"))
        .unwrap();
    terminal
        .backend()
        .buffer()
        .content
        .chunks(width.max(1) as usize)
        .map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>())
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn footer_metadata_and_conditional_warnings_stay_below_the_editor() {
    let mut app = App {
        settings: json!({"model":"GPT-6.2-Astra", "effort":"high"}),
        workspace: "~/Project/twilight-ai".into(),
        title: "构建 agentcore 本地 Rust CLI/TUI".into(),
        ..App::default()
    };
    app.editor.replace("continue editing".into());
    app.transcript.append("agent", "Ready to continue");
    let screen = render(&mut app, 140, 30);
    let rows = screen.lines().collect::<Vec<_>>();
    let metadata = rows[28];
    assert!(
        metadata.contains("GPT-6.2-Astra high · ~/Project/twilight-ai · "),
        "{metadata}"
    );
    assert!(metadata.contains('构') && metadata.contains("agentcore"));
    assert!(rows[29].contains("/ commands"));
    assert!(!screen.contains("local agent") && !screen.contains("session fixture"));
    assert!(!screen.contains("f2 to view"));
    assert!(screen.find("continue editing").unwrap() < screen.find("GPT-6.2-Astra").unwrap());

    app.warn("provider", "Model discovery failed");
    app.warn("turn", "Provider request failed");
    app.warn("turn", "Provider request failed");
    let screen = render(&mut app, 140, 30);
    assert!(
        screen
            .lines()
            .last()
            .unwrap()
            .trim_end()
            .ends_with("⚠ 2 warnings · f2 to view")
    );
    assert!(!screen.contains("Model discovery failed"));
    assert!(warning_key(&mut app, KeyEvent::from(KeyCode::F(2))));
    assert!(render(&mut app, 140, 30).contains("Model discovery failed"));
    assert!(warning_key(&mut app, KeyEvent::from(KeyCode::Esc)));
    assert!(!app.warnings_open);
    assert_eq!(app.editor.text, "continue editing");

    app.warn("turn", "");
    assert!(render(&mut app, 140, 30).contains("⚠ 1 warning · f2 to view"));
    app.warn("provider", "");
    assert!(!render(&mut app, 140, 30).contains("f2 to view"));
    assert!(warning_key(&mut app, KeyEvent::from(KeyCode::F(2))));
    assert!(!app.warnings_open);
}

#[test]
fn footer_and_warning_viewer_handle_resizes_and_unicode_without_moving_history() {
    let mut app = App {
        settings: json!({"model":"a-long-provider-model", "effort":"high"}),
        workspace: "~/Project/很长的工作目录/terminal".into(),
        title: "修复终端 👩‍💻 流式渲染 e\u{301}".into(),
        ..App::default()
    };
    app.transcript.append("agent", "Position stays here");
    let before = render(&mut app, 100, 32);
    app.warn(
        "provider",
        (0..100)
            .map(|n| format!("Warning detail {n}\n"))
            .collect::<String>(),
    );
    warning_key(&mut app, KeyEvent::from(KeyCode::F(2)));
    warning_key(&mut app, KeyEvent::from(KeyCode::End));
    let screen = render(&mut app, 100, 32);
    assert!(screen.contains("Warning detail 99"));
    assert!(app.warning_scroll > 0);
    for theme in Theme::ALL {
        app.theme = theme;
        for (width, height) in [(120, 40), (80, 24), (40, 12), (10, 5), (1, 1)] {
            render(&mut app, width, height);
        }
    }
    app.theme = Theme::Twilight;
    warning_key(&mut app, KeyEvent::from(KeyCode::F(2)));
    let after = render(&mut app, 100, 32);
    assert_eq!(
        before
            .lines()
            .position(|line| line.contains("Position stays here")),
        after
            .lines()
            .position(|line| line.contains("Position stays here")),
    );
}

#[test]
fn title_updates_preserve_newer_manual_edits_and_snapshot_history() {
    let mut app = App::default();
    apply(
        &mut app,
        json!({"type":"snapshot", "status":"running", "title":"", "titleRevision":0,
        "entries":[{"kind":"input","id":"first","text":"构建本地 agent\n支持 tui"}]}),
    );
    assert_eq!(app.title_preview, "构建本地 agent 支持 tui");
    app.update_title(&json!({"title":"Manual title", "titleRevision":2}));
    apply(
        &mut app,
        json!({"type":"snapshot", "status":"running", "title":"Generated title", "titleRevision":1}),
    );
    assert_eq!(app.title, "Manual title");
    assert_eq!(app.history.len(), 1);
    assert!(render(&mut app, 100, 24).contains("Manual title"));
    if let Some(home) = std::env::var_os("HOME") {
        let path = std::path::Path::new(&home).join("Project/twilight-ai");
        assert_eq!(
            display_workspace(&path.to_string_lossy()),
            "~/Project/twilight-ai"
        );
    }
}

#[tokio::test]
async fn slash_selectors_preview_complete_and_dismiss() {
    let mut app = App {
        settings: json!({"model":"fixture-model", "effort":"high"}),
        models: vec![json!({"id":"fixture-model", "name":"Fixture"})],
        status: "idle".into(),
        ..App::default()
    };
    let rpc = Rpc::new("http://127.0.0.1:1".into()).unwrap();
    let (tx, _rx) = mpsc::channel(8);
    let press = |app: &mut App, code| {
        menu_key(
            app,
            KeyEvent::new(code, KeyModifiers::NONE),
            &rpc,
            "fixture-session",
            &tx,
        )
    };

    app.editor.replace("/".into());
    let screen = render(&mut app, 100, 32);
    assert!(screen.contains("/model"));
    assert!(screen.contains("/effort"));
    assert!(press(&mut app, KeyCode::Enter));
    assert_eq!(app.editor.text, "/model ");
    assert!(render(&mut app, 100, 32).contains("Choose model"));
    assert!(press(&mut app, KeyCode::Tab));
    assert_eq!(app.editor.text, "/model fixture-model");

    app.editor.replace("/model fixture".into());
    let (_, items) = app.menu().unwrap();
    assert_eq!(items[0].value, "fixture-model");
    assert_eq!(items.last().unwrap().value, "fixture");

    app.editor.replace("/effort ".into());
    assert!(render(&mut app, 100, 32).contains("Reasoning effort"));
    app.editor.replace("/effort high".into());
    app.menu_state.select(Some(0));
    let (_, items) = app.menu().unwrap();
    assert_eq!(items[0].value, "high");
    assert!(items[0].current);
    assert!(press(&mut app, KeyCode::Tab));
    assert_eq!(app.editor.text, "/effort high");

    app.editor.replace("/theme ".into());
    app.menu_state.select(Some(1));
    assert_eq!(app.visible_theme(), Theme::Catppuccin);
    assert!(render(&mut app, 100, 32).contains("Theme · live preview"));
    assert!(press(&mut app, KeyCode::Esc));
    assert_eq!(app.visible_theme(), Theme::Twilight);
    assert_eq!(app.theme, Theme::Twilight);

    app.editor.replace("/effect".into());
    app.menu_dismissed = false;
    assert!(!press(&mut app, KeyCode::Enter));
    submit(&mut app, &rpc, "fixture-session", &tx);
    assert!(app.notice.contains("Unknown command"));
    assert_eq!(app.editor.text, "/effect");
}

#[test]
fn themes_render_history_selectors_and_unicode_editor_at_terminal_sizes() {
    let mut app = App {
        settings: json!({"model":"fixture-model", "effort":"high"}),
        status: "idle".into(),
        ..App::default()
    };
    app.transcript.append("agent", "Saved response 中文");
    app.transcript.tail();
    // Local help and notices also live in the transcript before a durable entry arrives.
    let screen = render(&mut app, 100, 32);
    assert!(screen.contains("Saved response"));
    assert!(screen.contains('中') && screen.contains('文'));
    app.editor.insert("中🙂文");
    app.editor.left();
    app.editor.backspace();
    assert_eq!(app.editor.text, "中文");
    app.editor.delete();
    assert_eq!(app.editor.text, "中");
    for theme in Theme::ALL {
        app.theme = theme;
        for text in ["/", "/theme ", "/effort ", "中文 input\n"] {
            app.editor.replace(text.into());
            for (width, height) in [(120, 40), (80, 24), (40, 12), (10, 5), (1, 1)] {
                let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
                let shown_theme = app.visible_theme();
                terminal
                    .draw(|frame| view::draw(frame, &mut app, "fixture-session"))
                    .unwrap();
                let background = terminal.backend().buffer()[(0, 0)].bg;
                assert!(
                    background == shown_theme.palette().bg
                        || background == shown_theme.palette().panel
                );
                if theme == Theme::Terminal && text != "/theme " {
                    assert_eq!(background, Color::Reset);
                }
                let cursor = terminal.get_cursor_position().unwrap();
                assert!(cursor.x < width && cursor.y < height);
            }
        }
    }
}

fn progress(app: &mut App, step: &str, generation: u64, sequence: u64, kind: &str, text: &str) {
    apply(
        app,
        json!({
            "type": "progress", "ownerKind": "turn", "effect": format!("effect-{step}"),
            "stepId": step, "generation": generation, "sequence": sequence,
            "kind": kind, "payload": text,
        }),
    );
}

#[test]
fn streamed_response_keeps_its_position_through_end_and_commit() {
    for (width, height) in [(100, 32), (40, 18)] {
        let mut app = App::default();
        app.transcript.tail();
        apply(
            &mut app,
            json!({"type":"snapshot", "status":"running", "entries":[
                {"kind":"input", "id":"input-1", "text":"greet"}
            ]}),
        );
        let initial = render(&mut app, width, height);
        progress(&mut app, "step-1", 1, 1, "model_text_delta", "Hello");
        progress(&mut app, "step-1", 1, 2, "model_text_delta", " world");
        let streamed = render(&mut app, width, height);
        assert!(streamed.contains("Hello world"));
        assert_eq!(
            initial.lines().position(|row| row.contains("greet")),
            streamed.lines().position(|row| row.contains("greet"))
        );
        progress(&mut app, "step-1", 1, 3, "end", "");
        assert_eq!(render(&mut app, width, height), streamed);
        apply(
            &mut app,
            json!({"type":"snapshot", "status":"running", "entries":[
                {"kind":"assistant", "id":"step-1", "text":"Hello world"}
            ]}),
        );
        assert_eq!(render(&mut app, width, height), streamed);
        // Progress may already be queued when the durable page arrives.
        progress(&mut app, "step-1", 1, 4, "model_text_delta", " stale");
        assert_eq!(render(&mut app, width, height), streamed);
        assert_eq!(streamed.matches("Hello world").count(), 1);
    }
}

#[test]
fn streaming_preserves_long_text_scrollback_and_interleaved_entries() {
    let mut app = App {
        status: "running".into(),
        running: true,
        ..App::default()
    };
    app.transcript.tail();
    let text = format!("START\n{}\nEND", "中文🙂 long response ".repeat(1200));
    for (index, character) in text.chars().enumerate() {
        progress(
            &mut app,
            "step-long",
            1,
            index as u64 + 1,
            "model_text_delta",
            &character.to_string(),
        );
        if index % 500 == 0 {
            render(&mut app, 80, 24);
        }
    }
    let bottom = render(&mut app, 80, 24);
    assert!(bottom.contains("END"));
    app.transcript.move_by(-100_000);
    let top = render(&mut app, 80, 24);
    assert!(top.contains("START"));
    // A local command can add an entry during streaming.
    app.transcript.append("help", "local help");
    let scroll = app.transcript.scroll;
    apply(
        &mut app,
        json!({"type":"snapshot", "status":"running", "entries":[
            {"kind":"assistant", "id":"step-long", "text":text}
        ]}),
    );
    assert_eq!(render(&mut app, 80, 24), top);
    assert_eq!(app.transcript.scroll, scroll);
    app.transcript.tail();
    assert!(render(&mut app, 80, 24).contains("local help"));
    for (width, height) in [(35, 20), (120, 40)] {
        app.transcript.move_by(-100_000);
        assert!(render(&mut app, width, height).contains("START"));
        app.transcript.tail();
        assert!(render(&mut app, width, height).contains("END"));
    }
}

#[test]
fn streaming_retries_and_snapshot_replays_reconcile_by_step() {
    let mut app = App {
        status: "running".into(),
        running: true,
        ..App::default()
    };
    progress(
        &mut app,
        "step-1",
        1,
        1,
        "model_text_delta",
        "discarded attempt",
    );
    progress(&mut app, "step-1", 2, 2, "reset", "");
    progress(
        &mut app,
        "step-1",
        1,
        99,
        "model_text_delta",
        "stale generation",
    );
    progress(&mut app, "step-1", 2, 3, "model_text_delta", "replacement");
    progress(&mut app, "step-1", 2, 3, "model_text_delta", "replacement");
    let before = render(&mut app, 80, 24);
    assert!(!before.contains("discarded") && !before.contains("stale"));
    assert_eq!(before.matches("replacement").count(), 1);
    let snapshot = json!({"type":"snapshot", "status":"running", "entries":[
        {"kind":"assistant", "id":"step-1", "text":"replacement"},
        {"kind":"tool_result", "id":"tool-1", "text":"tool output"}
    ]});
    apply(&mut app, snapshot.clone());
    progress(
        &mut app,
        "step-2",
        1,
        1,
        "model_text_delta",
        "next response",
    );
    let shown = render(&mut app, 80, 24);
    apply(&mut app, snapshot);
    assert_eq!(render(&mut app, 80, 24), shown);
    apply(
        &mut app,
        json!({"type":"snapshot", "status":"idle", "entries":[
            {"kind":"assistant", "id":"step-2", "text":"next response"}
        ]}),
    );
    let final_screen = render(&mut app, 80, 24);
    assert_eq!(final_screen.matches("next response").count(), 1);
    assert!(
        final_screen.find("tool output").unwrap() < final_screen.find("next response").unwrap()
    );

    app.status = "running".into();
    app.running = true;
    progress(
        &mut app,
        "failed-step",
        1,
        1,
        "model_text_delta",
        "unfinished",
    );
    apply(
        &mut app,
        json!({"type":"snapshot", "status":"idle", "entries":[]}),
    );
    progress(&mut app, "failed-step", 1, 2, "model_text_delta", "late");
    assert_eq!(render(&mut app, 80, 24), final_screen);

    apply(
        &mut app,
        json!({"type":"snapshot", "status":"running", "entries":[]}),
    );
    progress(
        &mut app,
        "error-step",
        1,
        1,
        "model_text_delta",
        "failed output",
    );
    apply(
        &mut app,
        json!({"type":"snapshot", "status":"idle", "error":"provider failed", "entries":[]}),
    );
    let error_screen = render(&mut app, 80, 24);
    progress(
        &mut app,
        "error-step",
        1,
        2,
        "model_text_delta",
        "late failed output",
    );
    assert_eq!(render(&mut app, 80, 24), error_screen);
}
