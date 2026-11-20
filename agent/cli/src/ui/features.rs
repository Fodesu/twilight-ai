use super::input::menu_key;
use super::layout::ScreenLayout;
use super::*;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
use ratatui::{Terminal, backend::TestBackend, layout::Rect, style::Color};

fn render(app: &mut App, width: u16, height: u16) -> String {
    let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
    terminal.draw(|frame| view::draw(frame, app)).unwrap();
    terminal
        .backend()
        .buffer()
        .content
        .chunks(width.max(1) as usize)
        .map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>())
        .collect::<Vec<_>>()
        .join("\n")
}

#[tokio::test]
async fn approval_list_owns_focus_preserves_drafts_and_scrolls_details_across_themes() {
    let rpc = Rpc::new("http://127.0.0.1:1".into()).unwrap();
    let (tx, mut rx) = mpsc::channel(8);
    let command = (0..30)
        .map(|line| format!("echo '命令 {line} 👩‍💻'"))
        .collect::<Vec<_>>()
        .join("\n");
    for theme in Theme::ALL {
        let mut app = App {
            theme,
            ..App::default()
        };
        app.editor.replace("/model my draft".into());
        apply(
            &mut app,
            json!({"type":"snapshot", "status":"approval", "entries":[
            {"kind":"assistant", "id":"calls", "calls":[
                {"CallID":"shell", "Name":"shell", "Input":{"command":command}},
                {"CallID":"edit", "Name":"edit_file", "Input":{"path":"你好.rs", "old":"before", "new":"after"}}
            ]}
        ], "responses":[{"id":"a", "callId":"shell"}, {"id":"b", "callId":"edit"}]}),
        );
        for (width, height) in [(120, 40), (40, 14), (10, 5), (1, 1), (80, 24)] {
            let screen = render(&mut app, width, height);
            if width >= 80 {
                assert!(screen.contains("Would you like to run the following command?"));
                assert!(screen.contains("2 pending"));
                assert!(screen.contains("› 1. Yes, allow once (y)"));
                let allow = screen
                    .lines()
                    .position(|line| line.contains("1. Yes"))
                    .unwrap();
                let reject = screen
                    .lines()
                    .position(|line| line.contains("2. No"))
                    .unwrap();
                assert_eq!(reject, allow + 1);
                assert!(!screen.contains("Choose model") && !screen.contains("/model my draft"));
            }
        }
        input::handle_key(&mut app, KeyCode::End.into(), &rpc, "fixture", &tx);
        let bottom = render(&mut app, 80, 24);
        assert!(bottom.contains("29"), "{bottom}");
        input::handle_key(&mut app, KeyCode::Home.into(), &rpc, "fixture", &tx);
        let top = render(&mut app, 80, 24);
        let first = top.lines().find(|line| line.contains("$ echo '")).unwrap();
        assert!(first.contains(" 0 "), "{top}");
        let scroll = app.transcript.scroll;
        input::handle_mouse(
            &mut app,
            MouseEvent {
                kind: MouseEventKind::ScrollDown,
                column: 10,
                row: 12,
                modifiers: KeyModifiers::NONE,
            },
            &rpc,
            "fixture",
            &tx,
        );
        assert_ne!(render(&mut app, 80, 24), top);
        assert_eq!(app.transcript.scroll, scroll);
        input::handle_key(&mut app, KeyCode::Down.into(), &rpc, "fixture", &tx);
        assert!(render(&mut app, 80, 24).contains("› 2. No, reject"));
        assert_eq!(app.transcript.scroll, scroll);
        app.approval_pane
            .sync(app.approvals.first(), &app.transcript);
        assert!(render(&mut app, 80, 24).contains("› 2. No, reject"));
        for code in [KeyCode::Char('x'), KeyCode::Backspace] {
            input::handle_key(&mut app, code.into(), &rpc, "fixture", &tx);
        }
        assert_eq!(app.editor.text, "/model my draft");
        assert!(rx.try_recv().is_err());
        app.warn("fixture", "A warning");
        app.warnings.open = true;
        input::handle_key(&mut app, KeyCode::Char('y').into(), &rpc, "fixture", &tx);
        assert!(!app.approval_pane.submitted);
        assert!(rx.try_recv().is_err());
        app.warnings.open = false;
        app.approvals.remove(0);
        let edit = render(&mut app, 80, 24);
        assert!(edit.contains("Would you like to make the following changes?"));
        assert!(edit.contains("- before") && edit.contains("+ after"));
        assert!(edit.contains("› 1. Yes, allow once"));
        app.approvals.clear();
        let restored = render(&mut app, 80, 24);
        assert!(restored.contains("/model my draft") && restored.contains("Choose model"));
    }
}

#[tokio::test]
async fn approval_choices_route_explicit_rpc_decisions_and_block_duplicate_submissions() {
    use std::io::{Read, Write};
    use std::net::TcpListener;

    for (keys, mouse_choice, approved) in [
        (vec![KeyCode::Enter], None, true),
        (vec![KeyCode::Down, KeyCode::Enter], None, false),
        (vec![KeyCode::Down, KeyCode::Up, KeyCode::Enter], None, true),
        (vec![KeyCode::Char('y')], None, true),
        (vec![KeyCode::Char('n')], None, false),
        (vec![KeyCode::Char('1')], None, true),
        (vec![KeyCode::Char('2')], None, false),
        (vec![KeyCode::Esc], None, false),
        (vec![KeyCode::Tab, KeyCode::Enter], None, false),
        (vec![], Some("1. Yes"), true),
        (vec![], Some("2. No"), false),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let rpc = Rpc::new(format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let fixture = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            let mut bytes = Vec::new();
            let (header_end, length) = loop {
                let mut buffer = [0; 4096];
                let size = stream.read(&mut buffer).unwrap();
                assert!(size > 0);
                bytes.extend_from_slice(&buffer[..size]);
                if let Some(end) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
                    let header = String::from_utf8_lossy(&bytes[..end]);
                    assert!(header.contains("/RespondToTool"));
                    let length = header
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().unwrap())
                        })
                        .unwrap();
                    break (end + 4, length);
                }
            };
            while bytes.len() < header_end + length {
                let mut buffer = [0; 4096];
                let size = stream.read(&mut buffer).unwrap();
                assert!(size > 0);
                bytes.extend_from_slice(&buffer[..size]);
            }
            let body: Value =
                serde_json::from_slice(&bytes[header_end..header_end + length]).unwrap();
            let response = r#"{"status":"accepted"}"#;
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", response.len(), response).unwrap();
            body
        });
        let mut app = App::default();
        app.editor.replace("Keep this draft".into());
        app.transcript
            .tool_call("shell", "shell", json!({"command":"echo approved"}));
        app.approvals = vec![json!({"id":"approval", "callId":"shell"})];
        let screen = render(&mut app, 100, 24);
        let (tx, mut rx) = mpsc::channel(8);
        for code in keys {
            input::handle_key(&mut app, code.into(), &rpc, "fixture", &tx);
        }
        if let Some(label) = mouse_choice {
            let row = screen
                .lines()
                .position(|line| line.contains(label))
                .unwrap() as u16;
            for kind in [
                MouseEventKind::Moved,
                MouseEventKind::Down(MouseButton::Left),
            ] {
                input::handle_mouse(
                    &mut app,
                    MouseEvent {
                        kind,
                        column: 12,
                        row,
                        modifiers: KeyModifiers::NONE,
                    },
                    &rpc,
                    "fixture",
                    &tx,
                );
            }
        }
        assert!(app.approval_pane.submitted);
        input::handle_key(&mut app, KeyCode::Enter.into(), &rpc, "fixture", &tx);
        let update = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(update, Update::Action { method, response_id: Some(id), result: Ok(_), .. } if method == "RespondToTool" && id == "approval")
        );
        assert_eq!(
            fixture.join().unwrap(),
            json!({"sessionId":"fixture", "responseId":"approval", "approved":approved})
        );
        assert!(rx.try_recv().is_err());
        assert_eq!(app.editor.text, "Keep this draft");
        app.approval_pane.retry("old-approval");
        assert!(app.approval_pane.submitted);
        app.approval_pane.retry("approval");
        assert!(!app.approval_pane.submitted);
    }
}

#[test]
fn messages_use_visual_hierarchy_without_conversation_role_titles() {
    for theme in Theme::ALL {
        let mut app = App {
            theme,
            ..App::default()
        };
        app.transcript
            .append("you", "Build the terminal\n支持中文 👩‍💻");
        app.transcript
            .append("agent", "I will inspect the workspace.");
        let mut terminal = Terminal::new(TestBackend::new(100, 30)).unwrap();
        terminal.draw(|frame| view::draw(frame, &mut app)).unwrap();
        let buffer = terminal.backend().buffer();
        let locate = |needle: &str| {
            (0..buffer.area.height)
                .find_map(|y| {
                    let row = (0..buffer.area.width)
                        .map(|x| buffer[(x, y)].symbol())
                        .collect::<String>();
                    row.find(needle)
                        .map(|index| (row[..index].chars().count() as u16, y))
                })
                .unwrap_or_else(|| panic!("missing {needle:?}"))
        };
        let (x, y) = locate("Build the terminal");
        let palette = theme.palette();
        assert_eq!(x, 2);
        for position in [
            (0, y),
            (99, y),
            (x, y),
            (x - 1, y),
            (x, y - 1),
            (x, y + 2),
            (95, y),
        ] {
            assert_eq!(
                buffer[position].bg,
                palette.input().bg.unwrap(),
                "{theme:?} {position:?}"
            );
        }
        assert_ne!(buffer[(x, y)].bg, palette.bg, "{theme:?}");
        let response = locate("I will inspect the workspace.");
        assert_eq!(buffer[response].bg, palette.bg);
        let screen = render(&mut app, 100, 30);
        assert!(
            !screen
                .lines()
                .any(|line| matches!(line.trim(), "you" | "agent"))
        );
        assert!(
            screen.contains('支')
                && screen.contains('持')
                && screen.contains('中')
                && screen.contains('文')
        );
        for (width, height) in [(40, 12), (10, 5), (1, 1)] {
            render(&mut app, width, height);
        }
    }
}

#[test]
fn composer_uses_message_background_inline_prompt_and_padding_while_scrolling() {
    for theme in Theme::ALL {
        for width in [40, 100] {
            for (text, first_symbol, cursor_column, cursor_row) in [
                (String::new(), "A", Some(0), 1),
                ("draft\n中文".into(), "d", Some(4), 2),
                ("x".repeat(160), "x", None, 1),
                (
                    "one\ntwo\nthree\nfour\nfive\nsix\n中文".into(),
                    "t",
                    Some(4),
                    5,
                ),
            ] {
                let mut app = App {
                    theme,
                    ..App::default()
                };
                app.editor.replace(text);
                let mut terminal = Terminal::new(TestBackend::new(width, 24)).unwrap();
                terminal.draw(|frame| view::draw(frame, &mut app)).unwrap();
                let editor = ScreenLayout::new(
                    Rect::new(0, 0, width, 24),
                    app.layout,
                    app.editor.text.split('\n').count(),
                    None,
                    0,
                    false,
                )
                .editor;
                let buffer = terminal.backend().buffer();
                let content_x = editor.x + 3;
                let first_row = editor.y + 1;
                let palette = theme.palette();
                assert_eq!(editor.x, 0);
                assert_eq!(editor.right(), width);
                assert_eq!(buffer[(editor.x + 1, first_row)].symbol(), "❯");
                assert_eq!(buffer[(editor.x + 1, first_row)].fg, palette.accent);
                assert_eq!(buffer[(content_x, first_row)].symbol(), first_symbol);
                for y in editor.y..editor.bottom() {
                    assert_eq!(buffer[(editor.x, y)].symbol(), " ");
                    for x in [editor.x, editor.x + 1, content_x, editor.right() - 1] {
                        assert_eq!(buffer[(x, y)].bg, palette.input().bg.unwrap());
                    }
                }
                for y in [editor.y, editor.bottom() - 1] {
                    for x in editor.x + 1..editor.right() {
                        assert_eq!(buffer[(x, y)].symbol(), " ");
                    }
                }
                for y in first_row + 1..editor.bottom() {
                    assert_eq!(buffer[(editor.x + 1, y)].symbol(), " ");
                }
                let cursor = terminal.get_cursor_position().unwrap();
                assert_eq!(
                    (cursor.x, cursor.y),
                    (
                        cursor_column.map_or(editor.right() - 2, |offset| content_x + offset),
                        editor.y + cursor_row,
                    )
                );
            }
        }
    }
}

#[tokio::test]
async fn slash_commands_and_selectors_rank_fuzzy_matches_and_complete() {
    let mut app = App {
        models: vec![
            json!({"id":"gpt-6.2-astra", "name":"Astra"}),
            json!({"id":"gpt-6.2-sol", "name":"Sol"}),
            json!({"id":"claude-sonnet-4", "name":"Claude"}),
        ],
        ..App::default()
    };
    let rpc = Rpc::new("http://127.0.0.1:1".into()).unwrap();
    let (tx, _rx) = mpsc::channel(8);
    for (query, kind, expected, completed) in [
        ("/mdl", Menu::Commands, "model", "/model "),
        ("/MDL", Menu::Commands, "model", "/model "),
        ("/ssn", Menu::Commands, "sessions", "/sessions"),
        ("/reasoning", Menu::Commands, "effort", "/effort "),
        ("/title", Menu::Commands, "title", "/title "),
        (
            "/model g62a",
            Menu::Models,
            "gpt-6.2-astra",
            "/model gpt-6.2-astra",
        ),
        ("/effort hgh", Menu::Effort, "high", "/effort high"),
        ("/effort balanced", Menu::Effort, "medium", "/effort medium"),
        (
            "/theme tkn",
            Menu::Themes,
            "tokyo-night",
            "/theme tokyo-night",
        ),
    ] {
        app.editor.replace(query.into());
        app.menu_state.select(Some(0));
        let (menu, items) = app.menu().unwrap();
        assert_eq!(menu, kind);
        assert_eq!(
            items.first().map(|i| i.value.as_str()),
            Some(expected),
            "{query}"
        );
        let screen = render(&mut app, 100, 30);
        assert!(screen.contains(expected), "{query}");
        input::handle_key(&mut app, KeyCode::Tab.into(), &rpc, "fixture", &tx);
        assert_eq!(app.editor.text, completed, "{query}");
    }
    app.editor.replace("/zzzzzz".into());
    assert!(app.menu().unwrap().1.is_empty());
    assert!(render(&mut app, 100, 30).contains("No matches"));
    app.editor.replace("/model private/custom-model".into());
    assert_eq!(
        app.menu().unwrap().1.last().unwrap().value,
        "private/custom-model"
    );
    app.editor.replace("/model g62a".into());
    input::handle_key(&mut app, KeyCode::Esc.into(), &rpc, "fixture", &tx);
    assert!(app.menu().is_none());
    assert_eq!(app.editor.text, "/model g62a");
}

#[test]
fn configured_status_position_preserves_content_across_themes_and_sizes() {
    for theme in Theme::ALL {
        let mut app = App {
            theme,
            settings: json!({"model":"GPT-6.2-Astra", "effort":"high"}),
            workspace: "~/Project/twilight-ai".into(),
            title: "构建本地终端 👩‍💻".into(),
            ..App::default()
        };
        app.transcript.append("agent", "Transcript content");
        app.editor.replace("Draft input".into());
        app.warn("provider", "Example warning");
        for (width, height) in [(140, 30), (80, 24), (40, 12), (10, 5), (1, 1)] {
            app.layout = serde_json::from_value(json!({})).unwrap();
            let bottom = render(&mut app, width, height);
            // Exercise the same shared configuration shape used by main.
            let config: crate::config::Config = serde_json::from_value(json!({
                "tui": {"status_position": "top"}
            }))
            .unwrap();
            app.layout = config.tui;
            let top = render(&mut app, width, height);
            let rows = height.min(2) as usize;
            assert_eq!(
                bottom
                    .lines()
                    .skip(height as usize - rows)
                    .collect::<Vec<_>>(),
                top.lines().take(rows).collect::<Vec<_>>(),
            );
            if width >= 80 {
                assert!(top.find("GPT-6.2-Astra").unwrap() < top.find("Draft input").unwrap());
                assert!(
                    bottom.find("Draft input").unwrap() < bottom.find("GPT-6.2-Astra").unwrap()
                );
                assert!(top.contains("Transcript content"));
            }
            app.editor.replace("/theme ".into());
            render(&mut app, width, height);
            app.approvals = vec![json!({"payload":"Approve this tool"})];
            render(&mut app, width, height);
            app.warnings.handle_key(KeyEvent::from(KeyCode::F(2)));
            render(&mut app, width, height);
            app.warnings.handle_key(KeyEvent::from(KeyCode::Esc));
            app.approvals.clear();
            app.editor.replace("Draft input".into());
        }
    }
    for value in [
        json!({"tui":{"status_position":"sideways"}}),
        json!({"tui":{"status_position":null}}),
        json!({"tui":{"unknown":true}}),
    ] {
        assert!(serde_json::from_value::<crate::config::Config>(value).is_err());
    }
}

#[tokio::test]
async fn editor_deletion_shortcuts_follow_cursor_word_and_line_boundaries() {
    let rpc = Rpc::new("http://127.0.0.1:1".into()).unwrap();
    let (tx, mut rx) = mpsc::channel(8);
    for (initial, code, modifiers, expected) in [
        (
            "hello world|",
            KeyCode::Backspace,
            KeyModifiers::CONTROL,
            "hello |",
        ),
        (
            "hello world   |",
            KeyCode::Backspace,
            KeyModifiers::CONTROL,
            "hello |",
        ),
        (
            "hello world| tail",
            KeyCode::Backspace,
            KeyModifiers::CONTROL,
            "hello | tail",
        ),
        (
            "foo/bar|",
            KeyCode::Backspace,
            KeyModifiers::CONTROL,
            "foo/|",
        ),
        (
            "修复 终端|",
            KeyCode::Backspace,
            KeyModifiers::CONTROL,
            "修复 终|",
        ),
        (
            "hello 👩‍💻|",
            KeyCode::Backspace,
            KeyModifiers::CONTROL,
            "hello |",
        ),
        (
            "first\nalpha beta| tail",
            KeyCode::Backspace,
            KeyModifiers::CONTROL,
            "first\nalpha | tail",
        ),
        (
            "first\nalpha| beta\nlast",
            KeyCode::Backspace,
            KeyModifiers::SUPER,
            "first\n| beta\nlast",
        ),
        (
            "first\n|tail",
            KeyCode::Backspace,
            KeyModifiers::SUPER,
            "first\n|tail",
        ),
        (
            "first\nalpha| beta\nlast",
            KeyCode::Delete,
            KeyModifiers::SUPER,
            "first\nalpha|\nlast",
        ),
        (
            "hello world|",
            KeyCode::Char('h'),
            KeyModifiers::CONTROL,
            "hello |",
        ),
        (
            "hello world|",
            KeyCode::Char('w'),
            KeyModifiers::CONTROL,
            "hello |",
        ),
        (
            "first\nalpha| tail",
            KeyCode::Char('u'),
            KeyModifiers::CONTROL,
            "first\n| tail",
        ),
        (
            "hello world|",
            KeyCode::Backspace,
            KeyModifiers::ALT,
            "hello |",
        ),
        ("e\u{301}|x", KeyCode::Backspace, KeyModifiers::NONE, "|x"),
        ("👩‍💻|x", KeyCode::Backspace, KeyModifiers::NONE, "|x"),
        ("|👩‍💻x", KeyCode::Delete, KeyModifiers::NONE, "|x"),
        ("|text", KeyCode::Backspace, KeyModifiers::CONTROL, "|text"),
        ("|", KeyCode::Backspace, KeyModifiers::SUPER, "|"),
        ("   |", KeyCode::Backspace, KeyModifiers::CONTROL, "|"),
        (
            "/model alpha|",
            KeyCode::Backspace,
            KeyModifiers::CONTROL,
            "/model |",
        ),
    ] {
        let (before, after) = initial.split_once('|').unwrap();
        let mut app = App::default();
        app.editor.replace(format!("{before}{after}"));
        app.editor.cursor = before.len();
        input::handle_key(
            &mut app,
            KeyEvent::new(code, modifiers),
            &rpc,
            "fixture",
            &tx,
        );
        let mut actual = app.editor.text.clone();
        actual.insert(app.editor.cursor, '|');
        assert_eq!(actual, expected, "{initial:?} {code:?} {modifiers:?}");
        render(&mut app, 80, 24);
    }
    assert!(rx.try_recv().is_err());

    let mut app = App::default();
    app.editor.replace("keep this draft".into());
    app.warn("provider", "Example warning");
    input::handle_key(&mut app, KeyCode::F(2).into(), &rpc, "fixture", &tx);
    input::handle_key(
        &mut app,
        KeyEvent::new(KeyCode::Backspace, KeyModifiers::SUPER),
        &rpc,
        "fixture",
        &tx,
    );
    assert_eq!(app.editor.text, "keep this draft");
    input::handle_key(&mut app, KeyCode::Esc.into(), &rpc, "fixture", &tx);
    input::handle_key(
        &mut app,
        KeyEvent::new(KeyCode::Enter, KeyModifiers::ALT),
        &rpc,
        "fixture",
        &tx,
    );
    assert_eq!(app.editor.text, "keep this draft\n");
    app.editor.replace(String::new());
    app.approvals = vec![json!({"id":"approval-id"})];
    input::handle_key(&mut app, KeyCode::Char('y').into(), &rpc, "fixture", &tx);
    assert!(app.editor.text.is_empty());
    let update = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(update, Update::Action { method, .. } if method == "RespondToTool"));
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
    assert!(app.warnings.handle_key(KeyEvent::from(KeyCode::F(2))));
    assert!(render(&mut app, 140, 30).contains("Model discovery failed"));
    assert!(app.warnings.handle_key(KeyEvent::from(KeyCode::Esc)));
    assert!(!app.warnings.open);
    assert_eq!(app.editor.text, "continue editing");

    app.warn("turn", "");
    assert!(render(&mut app, 140, 30).contains("⚠ 1 warning · f2 to view"));
    app.warn("provider", "");
    assert!(!render(&mut app, 140, 30).contains("f2 to view"));
    assert!(app.warnings.handle_key(KeyEvent::from(KeyCode::F(2))));
    assert!(!app.warnings.open);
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
    app.warnings.handle_key(KeyEvent::from(KeyCode::F(2)));
    app.warnings.handle_key(KeyEvent::from(KeyCode::End));
    let screen = render(&mut app, 100, 32);
    assert!(screen.contains("Warning detail 99"));
    assert!(app.warnings.scroll > 0);
    for theme in Theme::ALL {
        app.theme = theme;
        for (width, height) in [(120, 40), (80, 24), (40, 12), (10, 5), (1, 1)] {
            render(&mut app, width, height);
        }
    }
    app.theme = Theme::Twilight;
    app.warnings.handle_key(KeyEvent::from(KeyCode::F(2)));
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

    for (name, theme, background, accent) in [
        ("catpp", Theme::Catppuccin, 0x1e1e2e, 0x89b4fa),
        ("catppuccin", Theme::Catppuccin, 0x1e1e2e, 0x89b4fa),
        ("catppuccin-mocha", Theme::Catppuccin, 0x1e1e2e, 0x89b4fa),
        (
            "catppuccin-macchiato",
            Theme::CatppuccinMacchiato,
            0x24273a,
            0x8aadf4,
        ),
        (
            "catppuccin-frappe",
            Theme::CatppuccinFrappe,
            0x303446,
            0x8caaee,
        ),
        (
            "catppuccin-latte",
            Theme::CatppuccinLatte,
            0xeff1f5,
            0x1e66f5,
        ),
    ] {
        assert_eq!(Theme::parse(name), Some(theme));
        assert_eq!(Theme::parse(theme.name()), Some(theme));
        app.editor.replace(format!("/theme {name}"));
        app.menu_dismissed = false;
        app.menu_state.select(Some(0));
        assert_eq!(app.visible_theme(), theme, "{name}");
        let mut terminal = Terminal::new(TestBackend::new(100, 32)).unwrap();
        terminal.draw(|frame| view::draw(frame, &mut app)).unwrap();
        let rgb = |value| Color::Rgb((value >> 16) as u8, (value >> 8) as u8, value as u8);
        assert_eq!(terminal.backend().buffer()[(0, 0)].bg, rgb(background));
        assert_eq!(theme.palette().accent, rgb(accent));
        assert!(press(&mut app, KeyCode::Tab));
        assert_eq!(app.editor.text, format!("/theme {}", theme.name()));
        assert!(press(&mut app, KeyCode::Esc));
        assert_eq!(app.visible_theme(), Theme::Twilight);
    }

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
                terminal.draw(|frame| view::draw(frame, &mut app)).unwrap();
                let background = terminal.backend().buffer()[(0, 0)].bg;
                assert!(
                    background == shown_theme.palette().bg
                        || background == shown_theme.palette().panel
                        || background == shown_theme.palette().input().bg.unwrap()
                );
                if theme == Theme::Terminal && text != "/theme " {
                    assert!(matches!(background, Color::Reset | Color::DarkGray));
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
            json!({"type":"snapshot", "status":"running", "activity": {
                "turnId":"turn-1", "startedAtUnixMilli":chrono::Utc::now().timestamp_millis(),
                "phase":"thinking", "stepId":"step-1"
            }, "entries":[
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
fn activity_tracks_work_and_restores_completed_timing_without_moving_messages() {
    let completed = chrono::Local::now()
        .date_naive()
        .and_hms_opt(13, 59, 0)
        .unwrap()
        .and_local_timezone(chrono::Local)
        .single()
        .unwrap()
        .timestamp_millis();
    let clock = chrono::DateTime::from_timestamp_millis(completed)
        .unwrap()
        .with_timezone(&chrono::Local)
        .format("%-I:%M %p")
        .to_string();
    for theme in Theme::ALL {
        let mut app = App {
            theme,
            ..App::default()
        };
        let mut activity = json!({
            "turnId":"turn-1", "startedAtUnixMilli":completed - 224_000,
            "phase":"thinking", "stepId":"model-1"
        });
        apply(
            &mut app,
            json!({"type":"snapshot", "status":"running", "activity":activity,
            "entries":[{"kind":"input","id":"i1","text":"Track this work"}]}),
        );
        assert_eq!(
            app.activity.content_at(completed, false, false).as_deref(),
            Some("Working (3m 44s • Thinking)")
        );
        progress(&mut app, "model-1", 1, 1, "model_text_delta", "A response");
        assert!(
            app.activity
                .content(false, false)
                .unwrap()
                .contains("Generating response")
        );
        activity["phase"] = json!("tools");
        activity["stepId"] = json!("tools-1");
        activity["toolNames"] = json!(["shell", "read_file"]);
        apply(
            &mut app,
            json!({"type":"snapshot", "status":"running", "activity":activity}),
        );
        assert!(
            app.activity
                .content(false, false)
                .unwrap()
                .contains("Running shell, read_file")
        );
        assert!(
            app.activity
                .content(true, false)
                .unwrap()
                .contains("Waiting for approval")
        );
        assert!(
            app.activity
                .content(false, true)
                .unwrap()
                .contains("Reconnecting")
        );
        let working = render(&mut app, 100, 24);
        let message_row = working
            .lines()
            .position(|line| line.contains("Track this work"))
            .unwrap();
        let input_row = working
            .lines()
            .position(|line| line.contains("Ask anything"))
            .unwrap();
        let activity_row = working
            .lines()
            .position(|line| line.contains("Working ("))
            .unwrap();
        assert_eq!(activity_row + 2, input_row);
        activity["completedAtUnixMilli"] = json!(completed);
        activity["outcome"] = json!("completed");
        activity["phase"] = json!("");
        apply(
            &mut app,
            json!({"type":"snapshot", "status":"idle", "hasMore":true, "activity":activity}),
        );
        assert!(
            app.activity
                .content(false, false)
                .unwrap()
                .starts_with("Working (")
        );
        apply(
            &mut app,
            json!({"type":"snapshot", "status":"idle", "hasMore":false, "activity":activity}),
        );
        let expected = format!("Worked for 3m 44s • {clock}");
        assert_eq!(
            app.activity.content_at(completed, false, false).as_deref(),
            Some(expected.as_str())
        );
        assert_eq!(
            app.activity
                .content_at(completed + 60_000, false, false)
                .unwrap(),
            expected
        );
        let finished = render(&mut app, 100, 24);
        assert_eq!(
            finished
                .lines()
                .position(|line| line.contains("Track this work")),
            Some(message_row)
        );
        assert_eq!(
            finished
                .lines()
                .position(|line| line.contains("Worked for")),
            Some(activity_row)
        );
        let mut restored = App::default();
        apply(
            &mut restored,
            json!({"type":"snapshot", "status":"idle", "activity":activity}),
        );
        assert_eq!(
            restored
                .activity
                .content_at(completed, false, false)
                .unwrap(),
            expected
        );
        assert!(!restored.activity.tick());
        assert_eq!(
            restored
                .activity
                .content_at(completed, false, false)
                .unwrap(),
            expected
        );
        for (outcome, label) in [("stopped", "Stopped after"), ("failed", "Failed after")] {
            activity["outcome"] = json!(outcome);
            restored.activity.sync(&activity, true);
            assert!(
                restored
                    .activity
                    .content(false, false)
                    .unwrap()
                    .starts_with(label)
            );
        }
        activity["turnId"] = json!("turn-2");
        activity["startedAtUnixMilli"] = json!(completed);
        activity
            .as_object_mut()
            .unwrap()
            .remove("completedAtUnixMilli");
        activity["phase"] = json!("thinking");
        restored.activity.sync(&activity, false);
        assert_eq!(
            restored
                .activity
                .content_at(completed + 1000, false, false)
                .as_deref(),
            Some("Working (1s • Thinking)")
        );
        assert!(restored.activity.tick());
        for (width, height) in [(40, 12), (8, 5), (1, 1)] {
            render(&mut restored, width, height);
        }
    }
    for (seconds, expected) in [(0, "0s"), (59, "59s"), (60, "1m 0s"), (3661, "1h 1m 1s")] {
        let mut activity = activity::Activity::default();
        activity.sync(
            &json!({"turnId":"duration", "startedAtUnixMilli":completed - seconds * 1000,
            "completedAtUnixMilli":completed, "outcome":"completed"}),
            true,
        );
        assert!(
            activity
                .content_at(completed, false, false)
                .unwrap()
                .starts_with(&format!("Worked for {expected} •"))
        );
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

#[tokio::test]
async fn tool_blocks_use_distinct_colors_and_toggle_without_hover_highlighting() {
    let rpc = Rpc::new("http://127.0.0.1:1".into()).unwrap();
    let (tx, _rx) = mpsc::channel(8);
    for theme in Theme::ALL {
        for (width, height) in [(100, 30), (32, 18), (8, 14)] {
            let mut app = App {
                theme,
                ..App::default()
            };
            app.transcript
                .tool_call("read", "read_file", json!({"path":"你好.rs"}));
            let output = (0..80)
                .map(|row| format!("{row} 中文 👩‍💻 output"))
                .collect::<Vec<_>>()
                .join("\n");
            app.transcript
                .tool_result("read", "success", &json!({"text":output}).to_string());
            app.transcript.append("agent", "RESPONSE");
            render(&mut app, width, height);
            let block = app.tool_interaction.regions[0].body;
            let point = (block.right() - 1, block.bottom() - 1);
            let mouse = |kind, (column, row)| MouseEvent {
                kind,
                column,
                row,
                modifiers: KeyModifiers::NONE,
            };
            let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
            let frame = terminal.draw(|frame| view::draw(frame, &mut app)).unwrap();
            let idle = frame.buffer.clone();
            app.dirty = false;
            input::handle_mouse(
                &mut app,
                mouse(MouseEventKind::Moved, point),
                &rpc,
                "fixture",
                &tx,
            );
            assert!(!app.dirty);
            let frame = terminal.draw(|frame| view::draw(frame, &mut app)).unwrap();
            let buffer = frame.buffer;
            assert_eq!(buffer, &idle);
            for y in block.y..block.bottom() {
                for x in block.x..block.right() {
                    assert_eq!(
                        buffer[(x, y)].bg,
                        theme.palette().bg,
                        "{theme:?} {width}x{height}, ({x}, {y}), {:?}",
                        buffer[(x, y)]
                    );
                }
            }
            assert_eq!(buffer[(block.x, block.y)].symbol(), "•");
            assert_eq!(buffer[(block.x, block.y)].fg, theme.palette().muted);
            let reply = (0..height)
                .find(|y| buffer[(block.x, *y)].symbol() == "R")
                .unwrap();
            assert_eq!(buffer[(block.x, reply)].fg, theme.palette().text);
            assert_ne!(theme.palette().muted, theme.palette().text);
            input::handle_mouse(
                &mut app,
                mouse(MouseEventKind::Down(MouseButton::Left), point),
                &rpc,
                "fixture",
                &tx,
            );
            render(&mut app, width, height);
            assert!(app.tool_interaction.regions[0].expanded);
            input::handle_mouse(
                &mut app,
                mouse(MouseEventKind::Moved, (0, height - 1)),
                &rpc,
                "fixture",
                &tx,
            );
            app.transcript.move_by(30);
            let frame = terminal.draw(|frame| view::draw(frame, &mut app)).unwrap();
            let block = app.tool_interaction.regions[0].body;
            assert!(app.tool_interaction.regions[0].expanded);
            let buffer = frame.buffer;
            assert_eq!(
                buffer[(block.right() - 1, block.y)].bg,
                theme.palette().input().bg.unwrap()
            );
            let expanded = buffer.clone();
            let point = (block.right() - 1, block.bottom() - 1);
            app.dirty = false;
            input::handle_mouse(
                &mut app,
                mouse(MouseEventKind::Moved, point),
                &rpc,
                "fixture",
                &tx,
            );
            assert!(!app.dirty);
            let frame = terminal.draw(|frame| view::draw(frame, &mut app)).unwrap();
            assert_eq!(frame.buffer, &expanded);
            // The header is above the viewport. Any visible output row still collapses it.
            input::handle_mouse(
                &mut app,
                mouse(MouseEventKind::Down(MouseButton::Left), point),
                &rpc,
                "fixture",
                &tx,
            );
            let collapsed = render(&mut app, width, height);
            assert!(collapsed.contains("•"));
            assert!(!collapsed.contains("Show more") && !collapsed.contains("Hide"));
            assert!(!app.tool_interaction.regions[0].expanded);
            let block = app.tool_interaction.regions[0].body;
            // The separator below the block belongs to the transcript.
            input::handle_mouse(
                &mut app,
                mouse(
                    MouseEventKind::Down(MouseButton::Left),
                    (block.x, block.bottom()),
                ),
                &rpc,
                "fixture",
                &tx,
            );
            render(&mut app, width, height);
            assert!(!app.tool_interaction.regions[0].expanded);
            // Geometry is rebuilt after resizing, so the new header is also clickable.
            render(&mut app, width / 2, height);
            let block = app.tool_interaction.regions[0].body;
            input::handle_mouse(
                &mut app,
                mouse(MouseEventKind::Down(MouseButton::Left), (block.x, block.y)),
                &rpc,
                "fixture",
                &tx,
            );
            render(&mut app, width / 2, height);
            assert!(app.tool_interaction.regions[0].expanded);
        }
    }
}

#[tokio::test]
async fn tool_lifecycle_groups_exploration_updates_in_place_and_discloses_output() {
    for theme in Theme::ALL {
        let mut app = App {
            theme,
            ..App::default()
        };
        let first = json!({"type":"snapshot", "status":"running", "entries":[
            {"kind":"input", "id":"input", "text":"Inspect and validate"},
            {"kind":"assistant", "id":"a", "text":"Inspecting files", "calls":[
                {"CallID":"r", "Name":"read_file", "Input":{"path":"src/main.rs"}},
                {"CallID":"s", "Name":"search_text", "Input":{"pattern":"fn main", "path":"src"}}
            ]}
        ]});
        apply(&mut app, first.clone());
        let pending = render(&mut app, 100, 40);
        assert_eq!(pending.matches("Exploring").count(), 1);
        assert!(pending.contains("Read src/main.rs") && pending.contains("Search fn main in src"));
        let complete = json!({"type":"snapshot", "status":"running", "entries":[
            {"kind":"tool_result", "id":"s", "callId":"s", "status":"success", "text":r#"{"output":"SEARCH_SECRET","exitCode":0}"#},
            {"kind":"tool_result", "id":"r", "callId":"r", "status":"success", "text":r#"{"text":"1\tREAD_SECRET"}"#},
            {"kind":"assistant", "id":"b", "text":"Validating", "calls":[{"CallID":"cmd", "Name":"shell", "Input":{"command":"cargo check"}}]}
        ], "responses":[{"id":"approval", "callId":"cmd", "payload":{"command":"cargo check"}}]});
        apply(&mut app, complete.clone());
        let approved = render(&mut app, 100, 40);
        assert!(approved.contains("awaiting approval"));
        assert!(!approved.contains("SEARCH_SECRET") && !approved.contains("READ_SECRET"));
        assert!(!approved.contains("CallID") && !approved.contains("tool call"));
        let done = json!({"type":"snapshot", "status":"idle", "entries":[
            {"kind":"tool_result", "id":"cmd", "callId":"cmd", "status":"success", "text":r#"{"exitCode":2,"output":"one\ntwo\nthree\nfour\n\u001b[31mFIVE\u001b[0m"}"#},
            {"kind":"assistant", "id":"final", "text":"Validation failed"}
        ]});
        apply(&mut app, done.clone());
        let compact = render(&mut app, 100, 40);
        assert_eq!(compact.matches("• Explored").count(), 1);
        assert_eq!(compact.matches("cargo check").count(), 1);
        assert!(compact.contains("exit 2") && compact.contains("+2 lines"));
        assert!(compact.contains("FIVE") && !compact.lines().any(|line| line.trim() == "one"));
        assert!(compact.find("cargo check").unwrap() < compact.find("Validation failed").unwrap());
        apply(&mut app, first);
        apply(&mut app, complete);
        apply(&mut app, done);
        let rpc = Rpc::new("http://127.0.0.1:1".into()).unwrap();
        let (tx, _rx) = mpsc::channel(8);
        input::handle_key(
            &mut app,
            KeyEvent::new(KeyCode::Char('o'), KeyModifiers::CONTROL),
            &rpc,
            "session",
            &tx,
        );
        let shell_expanded = render(&mut app, 100, 40);
        assert!(shell_expanded.lines().any(|line| line.trim() == "one"));
        assert!(!shell_expanded.contains("READ_SECRET"));
        input::handle_key(
            &mut app,
            KeyEvent::new(KeyCode::Char('o'), KeyModifiers::CONTROL),
            &rpc,
            "session",
            &tx,
        );
        assert_eq!(render(&mut app, 100, 40), compact);

        let region = app
            .tool_interaction
            .regions
            .iter()
            .find(|region| region.id == "r")
            .unwrap()
            .clone();
        input::handle_mouse(
            &mut app,
            MouseEvent {
                kind: MouseEventKind::Moved,
                column: region.body.x + 1,
                row: region.body.y,
                modifiers: KeyModifiers::NONE,
            },
            &rpc,
            "session",
            &tx,
        );
        input::handle_key(
            &mut app,
            KeyEvent::new(KeyCode::Char('o'), KeyModifiers::CONTROL),
            &rpc,
            "session",
            &tx,
        );
        let expanded = render(&mut app, 100, 40);
        assert!(
            expanded.contains("SEARCH_SECRET")
                && expanded.contains("1    READ_SECRET")
                && expanded.contains("FIVE")
        );
        assert!(!expanded.contains("[31m"));
        assert!(!expanded.lines().any(|line| line.trim() == "one"));

        let block = app
            .tool_interaction
            .regions
            .iter()
            .find(|region| region.id == "r")
            .unwrap()
            .body;
        input::handle_mouse(
            &mut app,
            MouseEvent {
                kind: MouseEventKind::Down(MouseButton::Left),
                column: block.x,
                row: block.y,
                modifiers: KeyModifiers::NONE,
            },
            &rpc,
            "session",
            &tx,
        );
        assert_eq!(render(&mut app, 100, 40), compact);
        let block = app
            .tool_interaction
            .regions
            .iter()
            .find(|region| region.id == "r")
            .unwrap()
            .body;
        input::handle_mouse(
            &mut app,
            MouseEvent {
                kind: MouseEventKind::Down(MouseButton::Left),
                column: block.x,
                row: block.y,
                modifiers: KeyModifiers::NONE,
            },
            &rpc,
            "session",
            &tx,
        );
        assert!(render(&mut app, 100, 40).contains("READ_SECRET"));
        // Pointer motion within the same tool does not schedule another frame.
        app.dirty = false;
        let region = app
            .tool_interaction
            .regions
            .iter()
            .find(|region| region.id == "r")
            .unwrap()
            .body;
        input::handle_mouse(
            &mut app,
            MouseEvent {
                kind: MouseEventKind::Moved,
                column: region.x + 2,
                row: region.y,
                modifiers: KeyModifiers::NONE,
            },
            &rpc,
            "session",
            &tx,
        );
        assert!(!app.dirty);
        input::handle_mouse(
            &mut app,
            MouseEvent {
                kind: MouseEventKind::Moved,
                column: 99,
                row: 39,
                modifiers: KeyModifiers::NONE,
            },
            &rpc,
            "session",
            &tx,
        );
        input::handle_key(
            &mut app,
            KeyEvent::new(KeyCode::Char('o'), KeyModifiers::CONTROL),
            &rpc,
            "session",
            &tx,
        );
        assert!(render(&mut app, 100, 40).contains("READ_SECRET"));
        app.warnings.update("fixture", "A warning");
        app.warnings.open = true;
        input::handle_mouse(
            &mut app,
            MouseEvent {
                kind: MouseEventKind::Down(MouseButton::Left),
                column: block.x,
                row: block.y,
                modifiers: KeyModifiers::NONE,
            },
            &rpc,
            "session",
            &tx,
        );
        app.warnings.open = false;
        assert!(render(&mut app, 100, 40).contains("READ_SECRET"));
        for (width, height) in [(40, 12), (8, 5), (1, 1)] {
            render(&mut app, width, height);
        }
    }
}

#[tokio::test]
async fn resume_selector_searches_saved_titles_and_ids_and_preserves_history_until_selection() {
    let rpc = Rpc::new("http://127.0.0.1:1".into()).unwrap();
    let (tx, mut rx) = mpsc::channel(8);
    let mut app = App {
        session_id: "current-session".into(),
        sessions: vec![
            json!({"sessionId":"current-session", "title":"当前会话"}),
            json!({"sessionId":"parser-123", "title":"Improve parser recovery"}),
            json!({"sessionId":"unicode-456", "title":"优化输入框光标"}),
        ],
        ..App::default()
    };
    app.transcript
        .append("agent", "Keep the current conversation");
    for (query, expected) in [
        ("/resume prsr", "parser-123"),
        ("/resume UNICODE", "unicode-456"),
        ("/resume 光标", "unicode-456"),
        ("/resume current-session", "current-session"),
    ] {
        app.editor.replace(query.into());
        app.menu_state.select(Some(0));
        let (menu, items) = app.menu().unwrap();
        assert_eq!(menu, Menu::Sessions);
        assert_eq!(items[0].value, expected, "{query}");
        assert_eq!(items[0].current, expected == "current-session");
        input::handle_key(&mut app, KeyCode::Tab.into(), &rpc, "current-session", &tx);
        assert_eq!(app.editor.text, format!("/resume {expected}"));
    }
    app.editor.replace("/resume ".into());
    for theme in Theme::ALL {
        app.theme = theme;
        let screen = render(&mut app, 120, 30);
        assert!(screen.contains("Resume session") && screen.contains("Improve parser recovery"));
        assert!(screen.contains("Keep the current conversation"));
        for (width, height) in [(80, 24), (40, 12), (10, 5), (1, 1)] {
            render(&mut app, width, height);
        }
    }
    app.menu_state.select(Some(0));
    input::handle_key(&mut app, KeyCode::Down.into(), &rpc, "current-session", &tx);
    assert_eq!(app.menu_state.selected(), Some(1));
    input::handle_key(&mut app, KeyCode::Esc.into(), &rpc, "current-session", &tx);
    assert!(app.menu().is_none());
    assert!(rx.try_recv().is_err());
    assert!(render(&mut app, 120, 30).contains("Keep the current conversation"));

    app.menu_dismissed = false;
    input::handle_key(
        &mut app,
        KeyCode::Enter.into(),
        &rpc,
        "current-session",
        &tx,
    );
    let update = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    match update {
        Update::Action {
            method,
            session,
            draft,
            ..
        } => {
            assert_eq!(method, "GetTranscript");
            assert_eq!(session, "current-session");
            assert_eq!(draft.as_deref(), Some("/resume parser-123"));
        }
        _ => panic!("expected a session resume request"),
    }
    for command in ["/resume", "/sessions"] {
        app.editor.replace(command.into());
        submit(&mut app, &rpc, "current-session", &tx);
        assert_eq!(app.editor.text, "/resume ");
    }
    app.sessions.clear();
    app.sessions_loading = true;
    assert!(render(&mut app, 120, 30).contains("Loading saved sessions"));
    app.sessions_loading = false;
    app.sessions_error = true;
    assert!(render(&mut app, 120, 30).contains("Could not load sessions"));
    app.sessions_error = false;
    assert!(render(&mut app, 120, 30).contains("No saved sessions"));
}

#[tokio::test]
async fn startup_resume_picker_searches_without_creating_or_submitting_to_a_session() {
    let rpc = Rpc::new("http://127.0.0.1:1".into()).unwrap();
    let (tx, mut rx) = mpsc::channel(8);
    let mut app = App {
        selecting_session: true,
        sessions: vec![json!({"sessionId":"saved-parser", "title":"Improve parser"})],
        ..App::default()
    };
    for character in "prsr".chars() {
        input::handle_key(&mut app, KeyCode::Char(character).into(), &rpc, "", &tx);
    }
    assert_eq!(app.menu().unwrap().1[0].value, "saved-parser");
    assert!(rx.try_recv().is_err());
    for theme in Theme::ALL {
        app.theme = theme;
        let screen = render(&mut app, 120, 30);
        assert!(screen.contains("Resume session") && screen.contains("Improve parser"));
        assert!(!screen.contains("What are we building?"));
        for (width, height) in [(80, 24), (40, 12), (10, 5), (1, 1)] {
            render(&mut app, width, height);
        }
    }
    input::handle_key(&mut app, KeyCode::Tab.into(), &rpc, "", &tx);
    assert_eq!(app.editor.text, "saved-parser");
    assert_eq!(app.menu().unwrap().1[0].value, "saved-parser");
    app.warn("ListSessions", "Fixture connection failure");
    input::handle_key(&mut app, KeyCode::F(2).into(), &rpc, "", &tx);
    assert!(render(&mut app, 120, 30).contains("Fixture connection failure"));
    input::handle_key(&mut app, KeyCode::Esc.into(), &rpc, "", &tx);
    assert!(!app.quit && !app.warnings.open);
    input::handle_key(&mut app, KeyCode::Enter.into(), &rpc, "", &tx);
    let update = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    match update {
        Update::Action { method, draft, .. } => {
            assert_eq!(method, "GetTranscript");
            assert_eq!(draft.as_deref(), Some("/resume saved-parser"));
        }
        _ => panic!("expected a resume request"),
    }
    app.sessions.clear();
    input::handle_key(&mut app, KeyCode::Enter.into(), &rpc, "", &tx);
    assert!(rx.try_recv().is_err());
    for key in [
        KeyCode::Esc.into(),
        KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL),
        KeyEvent::new(KeyCode::Char('q'), KeyModifiers::CONTROL),
    ] {
        app.quit = false;
        input::handle_key(&mut app, key, &rpc, "", &tx);
        assert!(app.quit);
    }
}
