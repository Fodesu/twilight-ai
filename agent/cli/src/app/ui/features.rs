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

#[test]
fn background_shell_selector_shows_output_and_elapsed_time() {
    let rpc = Rpc::new("http://127.0.0.1:1".into()).unwrap();
    let (tx, _rx) = mpsc::channel(8);
    let mut app = App {
        settings: json!({"model":"GPT-6.2-Astra", "effort":"high"}),
        workspace: "~/workspace".into(),
        title: "Build".into(),
        ..App::default()
    };
    apply(
        &mut app,
        json!({"type":"snapshot", "status":"idle", "entries":[], "backgroundShells":[
            {"id":"shell-a", "command":"cargo test", "status":"running", "output":"Compiling agent\nrunning checks\n", "elapsedSeconds":125},
            {"id":"shell-b", "command":"npm run build", "status":"exited", "output":"built\n", "elapsedSeconds":61, "exitCode":0}
        ]}),
    );
    let spinner_start = Instant::now();
    let initial_spinner = app.shells.compact_label();
    assert!(!app.shells.tick(spinner_start));
    assert!(app.shells.tick(spinner_start + Duration::from_millis(100)));
    assert_ne!(app.shells.compact_label(), initial_spinner);
    let compact = render(&mut app, 100, 24);
    assert!(compact.contains("⠙ 1 shell"));
    assert!(!compact.contains("cargo test"));
    let metadata_row = compact
        .lines()
        .position(|line| line.contains("GPT-"))
        .unwrap();
    let footer_row = metadata_row + 1;
    let shell_row = compact
        .lines()
        .position(|line| line.contains("⠙ 1 shell"))
        .unwrap();
    assert_eq!(shell_row, footer_row, "{compact}");
    assert!(shell_row > metadata_row, "{compact}");
    let footer = compact.lines().nth(footer_row).unwrap();
    assert_eq!(
        footer.chars().position(|character| character == '⠙'),
        footer
            .chars()
            .position(|character| character == '?')
            .map(|column| column + 4)
    );
    assert!(!compact.contains('┌') && !compact.contains('│'));
    input::handle_key(&mut app, KeyCode::Enter.into(), &rpc, "fixture", &tx);
    assert!(!app.shells.is_open());
    input::handle_key(&mut app, KeyCode::Down.into(), &rpc, "fixture", &tx);
    assert!(app.shells.is_focused());
    let mut focused_terminal = Terminal::new(TestBackend::new(100, 24)).unwrap();
    focused_terminal
        .draw(|frame| view::draw(frame, &mut app))
        .unwrap();
    let focused_buffer = focused_terminal.backend().buffer();
    let (focused_row, focused_start) = focused_buffer
        .content
        .chunks(100)
        .enumerate()
        .find_map(|(row_index, row)| {
            row.windows(2)
                .position(|cells| cells[0].symbol() == "⠙" && cells[1].symbol() == " ")
                .map(|column| (row_index, column))
        })
        .unwrap();
    assert_eq!(
        focused_buffer[(focused_start as u16 + 8, focused_row as u16)].bg,
        app.visible_palette().selection
    );
    assert_ne!(
        focused_buffer[(focused_start as u16 + 9, focused_row as u16)].bg,
        app.visible_palette().selection
    );
    input::handle_key(&mut app, KeyCode::Up.into(), &rpc, "fixture", &tx);
    assert!(!app.shells.is_focused());
    input::handle_key(&mut app, KeyCode::Down.into(), &rpc, "fixture", &tx);
    assert!(app.shells.is_focused());
    input::handle_key(&mut app, KeyCode::Enter.into(), &rpc, "fixture", &tx);
    assert!(app.shells.is_open());
    let list = render(&mut app, 100, 24);
    assert!(list.contains("cargo test") && list.contains("npm run build"));
    assert!(list.contains("• cargo test · ⠙ · 2m 5s"));
    assert!(!list.contains("› cargo test"));
    assert!(!list.contains("Compiling agent"));
    let mut terminal = Terminal::new(TestBackend::new(100, 24)).unwrap();
    terminal.draw(|frame| view::draw(frame, &mut app)).unwrap();
    let buffer = terminal.backend().buffer();
    let selected_row = buffer
        .content
        .chunks(100)
        .position(|row| {
            row.iter()
                .map(|cell| cell.symbol())
                .collect::<String>()
                .contains("cargo test")
        })
        .unwrap();
    let selected_column = buffer.content[selected_row * 100..(selected_row + 1) * 100]
        .iter()
        .position(|cell| cell.symbol() == "c")
        .unwrap();
    assert_eq!(
        buffer[(selected_column as u16, selected_row as u16)].bg,
        app.visible_palette().selection
    );
    assert_eq!(
        buffer[(98, selected_row as u16)].bg,
        app.visible_palette().selection
    );
    input::handle_key(&mut app, KeyCode::Down.into(), &rpc, "fixture", &tx);
    input::handle_key(&mut app, KeyCode::Up.into(), &rpc, "fixture", &tx);
    input::handle_key(&mut app, KeyCode::Enter.into(), &rpc, "fixture", &tx);
    let expanded = render(&mut app, 100, 24);
    assert!(expanded.contains("Compiling agent"));
    assert!(expanded.contains("Running"));
    assert!(!expanded.contains('┌') && !expanded.contains('│'));
    input::handle_key(&mut app, KeyCode::Esc.into(), &rpc, "fixture", &tx);
    let list = render(&mut app, 100, 24);
    assert!(!list.contains("Compiling agent") && list.contains("cargo test"));
    input::handle_key(&mut app, KeyCode::Esc.into(), &rpc, "fixture", &tx);
    let compact = render(&mut app, 100, 24);
    assert!(!compact.contains("cargo test") && compact.contains("⠙ 1 shell"));
}

#[test]
fn background_shell_completion_removes_the_running_indicator() {
    let mut app = App {
        settings: json!({"model":"GPT-6.2-Astra"}),
        workspace: "~/workspace".into(),
        ..App::default()
    };
    apply(
        &mut app,
        json!({"type":"snapshot", "status":"idle", "entries":[], "backgroundShells":[
            {"id":"shell-a", "command":"cargo test", "status":"running", "output":"", "elapsedSeconds":2}
        ]}),
    );
    assert!(app.notice.is_empty());
    apply(
        &mut app,
        json!({"type":"snapshot", "status":"idle", "entries":[], "backgroundShells":[
            {"id":"shell-a", "command":"cargo test", "status":"exited", "output":"ok\n", "elapsedSeconds":3, "exitCode":0}
        ]}),
    );
    assert!(app.notice.is_empty());
    let screen = render(&mut app, 100, 24);
    assert!(screen.contains("?"));
    assert!(!screen.contains("finished"));
    assert!(!screen.contains("⠋ 1 shell"));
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
            matches!(update, Update::Action { method, response_id: Some(id), result: Ok(_), .. } if method == RpcMethod::RespondToTool && id == "approval")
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
        assert_eq!(buffer[(0, y)].symbol(), "›");
        assert_eq!(buffer[(0, y)].fg, palette.accent);
        for position in [(0, y), (99, y), (x, y), (x, y - 1), (x, y + 2), (95, y)] {
            assert_eq!(
                buffer[position].bg,
                palette.input().bg.unwrap(),
                "{theme:?} {position:?}"
            );
        }
        if palette.panel != Color::Reset {
            assert_ne!(buffer[(x, y)].bg, palette.bg, "{theme:?}");
        }
        let response = locate("I will inspect the workspace.");
        assert_eq!(response.0, 2);
        assert_eq!(buffer[(0, response.1)].symbol(), "•");
        assert_eq!(buffer[(0, response.1)].fg, palette.accent);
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
                    0,
                    0,
                )
                .editor;
                let buffer = terminal.backend().buffer();
                let content_x = editor.x + 2;
                let first_row = editor.y + 1;
                let palette = theme.palette();
                assert_eq!(editor.x, 0);
                assert_eq!(editor.right(), width);
                assert_eq!(buffer[(editor.x, first_row)].symbol(), "›");
                assert_eq!(buffer[(editor.x, first_row)].fg, palette.accent);
                assert_eq!(buffer[(content_x, first_row)].symbol(), first_symbol);
                for y in editor.y..editor.bottom() {
                    assert_eq!(
                        buffer[(editor.x, y)].symbol(),
                        if y == first_row { "›" } else { " " }
                    );
                    for x in [editor.x, editor.x + 1, content_x, editor.right() - 1] {
                        assert_eq!(buffer[(x, y)].bg, palette.input().bg.unwrap());
                    }
                }
                for y in [editor.y, editor.bottom() - 1] {
                    for x in editor.x..editor.right() {
                        assert_eq!(buffer[(x, y)].symbol(), " ");
                    }
                }
                for y in first_row + 1..editor.bottom() {
                    assert_eq!(buffer[(editor.x, y)].symbol(), " ");
                }
                let cursor = terminal.get_cursor_position().unwrap();
                assert_eq!(
                    (cursor.x, cursor.y),
                    (
                        cursor_column.map_or(editor.right() - 1, |offset| content_x + offset),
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
        ("/que", Menu::Commands, "queue", "/queue "),
        ("/reasoning", Menu::Commands, "effort", "/effort "),
        ("/title", Menu::Commands, "title", "/title "),
        ("/cmpct", Menu::Commands, "compact", "/compact"),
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

#[tokio::test]
async fn message_submission_defaults_to_active_turn_and_queue_targets_next_turn() {
    let rpc = Rpc::new("http://127.0.0.1:1".into()).unwrap();
    let (tx, mut rx) = mpsc::channel(8);
    let mut app = App::default();

    for (text, expected_draft) in [
        ("continue this turn", "continue this turn"),
        ("/queue do this next", "/queue do this next"),
    ] {
        app.editor.replace(text.into());
        submit(&mut app, &rpc, "fixture", &tx);
        let update = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(update, Update::Action {
            method: RpcMethod::SendMessage,
            draft: Some(draft),
            ..
        } if draft == expected_draft));
    }

    app.editor.replace("/steer do this now".into());
    submit(&mut app, &rpc, "fixture", &tx);
    assert!(app.notice.contains("Unknown command"));
    assert!(rx.try_recv().is_err());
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
async fn input_arrows_browse_history_and_restore_multiline_draft() {
    let rpc = Rpc::new("http://127.0.0.1:1".into()).unwrap();
    let (tx, mut rx) = mpsc::channel(8);
    let mut app = App::default();
    let snapshot = json!({"type":"snapshot", "status":"idle", "entries":[
        {"id":"first", "kind":"input", "text":"first prompt"},
        {"id":"second", "kind":"input", "text":"second prompt"}
    ]});
    apply(&mut app, snapshot.clone());
    apply(&mut app, snapshot);
    assert_eq!(app.history.len(), 2);
    assert_eq!(app.history_index, 2);
    app.transcript.scroll = 5;
    app.editor.replace("draft".into());
    for code in [KeyCode::Up, KeyCode::Up, KeyCode::Up] {
        input::handle_key(&mut app, code.into(), &rpc, "fixture", &tx);
    }
    assert_eq!(app.editor.text, "first prompt");
    for (code, expected) in [
        (KeyCode::Down, "second prompt"),
        (KeyCode::Down, "draft"),
        (KeyCode::Down, "draft"),
    ] {
        input::handle_key(&mut app, code.into(), &rpc, "fixture", &tx);
        assert_eq!(app.editor.text, expected);
    }
    for character in ['p', 'n'] {
        input::handle_key(
            &mut app,
            KeyEvent::new(KeyCode::Char(character), KeyModifiers::CONTROL),
            &rpc,
            "fixture",
            &tx,
        );
        assert_eq!(app.editor.text, "draft");
        assert_eq!(app.history_index, 2);
    }
    assert_eq!(app.transcript.scroll, 5);
    assert!(rx.try_recv().is_err());
    app.editor.replace("first draft\n👩‍💻 current".into());
    app.editor.cursor = "first draft\n👩‍💻 ".len();

    input::handle_key(&mut app, KeyEvent::from(KeyCode::Up), &rpc, "fixture", &tx);
    assert_eq!(app.editor.text, "first draft\n👩‍💻 current");
    assert_eq!(app.editor.cursor, 3);

    input::handle_key(&mut app, KeyEvent::from(KeyCode::Up), &rpc, "fixture", &tx);
    assert_eq!(app.editor.text, "second prompt");
    input::handle_key(&mut app, KeyEvent::from(KeyCode::Up), &rpc, "fixture", &tx);
    assert_eq!(app.editor.text, "first prompt");

    for _ in 0..2 {
        input::handle_key(
            &mut app,
            KeyEvent::from(KeyCode::Down),
            &rpc,
            "fixture",
            &tx,
        );
    }
    assert_eq!(app.editor.text, "first draft\n👩‍💻 current");
    assert_eq!(app.editor.cursor, 3);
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
    assert!(matches!(update, Update::Action { method, .. } if method == RpcMethod::RespondToTool));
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
    assert!(rows[29].starts_with("   ?"), "{}", rows[29]);
    assert_eq!(rows[29].chars().take(3).collect::<String>(), "   ");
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
        settings: json!({"model":"fixture-model", "effort":"high", "permissionMode":"ask_for_approval"}),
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
    assert!(!screen.contains("navigate · Enter select"));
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

    app.editor.replace("/mode ".into());
    let (menu, items) = app.menu().unwrap();
    assert_eq!(menu, Menu::PermissionModes);
    assert_eq!(items.len(), 4);
    assert_eq!(items[1].value, "ask_for_approval");
    assert!(items[1].current);
    assert!(render(&mut app, 100, 32).contains("Ask for Approval"));
    app.menu_state.select(Some(3));
    assert!(press(&mut app, KeyCode::Enter));
    assert!(app.editor.text.is_empty());
    assert_eq!(app.notice, "Saving permission mode…");

    app.editor.replace("/theme ".into());
    app.menu_state.select(Some(1));
    assert_eq!(app.visible_theme(), Theme::Catppuccin);
    assert!(render(&mut app, 100, 32).contains("Theme · live preview"));
    assert!(press(&mut app, KeyCode::Esc));
    assert_eq!(app.visible_theme(), Theme::Twilight);
    assert_eq!(app.theme, Theme::Twilight);

    for (name, theme, background, accent) in [
        ("catpp", Theme::Catppuccin, 0, 0x63a8f8),
        ("catppuccin", Theme::Catppuccin, 0, 0x63a8f8),
        ("catppuccin-mocha", Theme::Catppuccin, 0, 0x63a8f8),
        (
            "catppuccin-macchiato",
            Theme::CatppuccinMacchiato,
            0,
            0x63a8f8,
        ),
        ("catppuccin-frappe", Theme::CatppuccinFrappe, 0, 0x63a8f8),
        ("catppuccin-latte", Theme::CatppuccinLatte, 0, 0x1c64c8),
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
        let expected_background = if background == 0 {
            Color::Reset
        } else {
            rgb(background)
        };
        assert_eq!(terminal.backend().buffer()[(0, 0)].bg, expected_background);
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
fn keyboard_help_replaces_footer_shortcuts_with_a_key_value_panel() {
    let mut app = App::default();
    let footer = render(&mut app, 100, 24);
    assert!(footer.lines().last().unwrap().contains("?"));
    assert!(!footer.contains("Ctrl+O hovered item"));

    let rpc = Rpc::new("http://127.0.0.1:1".into()).unwrap();
    let (tx, _rx) = mpsc::channel(8);
    input::handle_key(&mut app, KeyCode::Char('?').into(), &rpc, "fixture", &tx);
    let help = render(&mut app, 100, 24);
    for row in [
        "Keyboard shortcuts",
        "Enter         Send message",
        "Alt+Enter     Insert a newline",
        "↑ / ↓     Browse input history",
        "/             Search slash commands",
        "Ctrl+O        Expand or collapse",
    ] {
        assert!(help.contains(row), "missing {row:?} in {help}");
    }
    assert!(!help.contains('┌') && !help.contains('┐') && !help.contains('│'));
    input::handle_key(&mut app, KeyCode::Esc.into(), &rpc, "fixture", &tx);
    assert!(!app.help_open);
    assert!(!render(&mut app, 100, 24).contains("Keyboard shortcuts"));
    app.editor.replace("What".into());
    input::handle_key(&mut app, KeyCode::Char('?').into(), &rpc, "fixture", &tx);
    assert_eq!(app.editor.text, "What?");
    assert!(!app.help_open);
}

#[tokio::test]
async fn startup_resume_latest_uses_the_most_recently_created_session() {
    use std::{
        io::{Read, Write},
        net::TcpListener,
    };

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let rpc = Rpc::new(format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let mut request = Vec::new();
        let (body_start, body_length) = loop {
            let mut chunk = [0; 4096];
            let length = stream.read(&mut chunk).unwrap();
            assert!(length > 0);
            request.extend_from_slice(&chunk[..length]);
            let Some(header_end) = request.windows(4).position(|part| part == b"\r\n\r\n") else {
                continue;
            };
            let header = String::from_utf8_lossy(&request[..header_end]);
            assert!(header.contains("/ListSessions"), "{header}");
            let body_length = header
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().unwrap())
                })
                .unwrap();
            break (header_end + 4, body_length);
        };
        while request.len() < body_start + body_length {
            let mut chunk = [0; 4096];
            let length = stream.read(&mut chunk).unwrap();
            assert!(length > 0);
            request.extend_from_slice(&chunk[..length]);
        }
        let response = json!({
            "sessions": [
                {"sessionId":"older", "createdAtUnixMilli":10},
                {"sessionId":"newest", "createdAtUnixMilli":20}
            ],
            "hasMore":false
        })
        .to_string();
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            response.len(),
            response
        )
        .unwrap();
    });

    assert_eq!(latest_session(&rpc).await.unwrap(), "newest");
    server.join().unwrap();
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
fn turn_completion_is_scrollable_history_and_running_activity_stays_live() {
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
        let input = json!({"kind":"input","id":"i1","text":"Track this work"});
        apply(
            &mut app,
            json!({"type":"snapshot", "status":"running", "activity":activity,
            "entries":[input]}),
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
        for (approval, reconnecting, phase) in [
            (false, false, "Running shell, read_file"),
            (true, false, "Waiting for approval"),
            (false, true, "Reconnecting"),
        ] {
            assert!(
                app.activity
                    .content(approval, reconnecting)
                    .unwrap()
                    .contains(phase)
            );
        }
        let working = render(&mut app, 100, 24);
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
        let answer = json!({"kind":"assistant", "id":"model-1", "text":"A response"});
        let completion = json!({"kind":"turn_completed", "id":"turn-1", "activity":activity});
        let final_page = json!({"type":"snapshot", "status":"idle", "hasMore":false,
            "activity":activity, "entries":[answer, completion]});
        apply(&mut app, final_page.clone());
        apply(&mut app, final_page);
        assert!(app.activity.content(false, false).is_none());
        let expected = format!("Worked for 3m 44s • {clock}");
        let finished = render(&mut app, 100, 24);
        assert_eq!(finished.matches(&expected).count(), 1, "{finished}");
        let answer_row = finished
            .lines()
            .position(|line| line.contains("A response"))
            .unwrap();
        let completion_row = finished
            .lines()
            .position(|line| line.contains(&expected))
            .unwrap();
        assert_eq!(completion_row, answer_row + 2, "{finished}");
        assert!(completion_row < activity_row, "{finished}");
        assert!(!finished.contains("Working ("));

        // Pagination and resume reconstruct completion rows from durable entries.
        let mut restored = App {
            theme,
            ..App::default()
        };
        for entry in [input, answer, completion] {
            apply(
                &mut restored,
                json!({"type":"snapshot", "status":"idle", "activity":activity,
                "entries":[entry]}),
            );
        }
        assert_eq!(render(&mut restored, 100, 24), finished);
        assert!(!restored.activity.tick());
        activity["turnId"] = json!("turn-2");
        activity["startedAtUnixMilli"] = json!(completed);
        activity
            .as_object_mut()
            .unwrap()
            .remove("completedAtUnixMilli");
        activity["phase"] = json!("thinking");
        let second_input = json!({"kind":"input", "id":"i2", "text":"Next turn"});
        apply(
            &mut restored,
            json!({"type":"snapshot", "status":"running", "activity":activity,
            "entries":[second_input]}),
        );
        assert_eq!(
            restored
                .activity
                .content_at(completed + 1000, false, false)
                .as_deref(),
            Some("Working (1s • Thinking)")
        );
        assert!(restored.activity.tick());
        let next = render(&mut restored, 100, 24);
        assert!(next.find(&expected).unwrap() < next.find("Next turn").unwrap());
        activity["completedAtUnixMilli"] = json!(completed + 2000);
        apply(
            &mut restored,
            json!({"type":"snapshot", "status":"idle", "activity":activity,
            "entries":[{"kind":"assistant", "id":"a2", "text":"Second answer"},
                {"kind":"turn_completed", "id":"turn-2", "activity":activity}]}),
        );
        assert_eq!(
            render(&mut restored, 100, 24).matches("Worked for").count(),
            2
        );
        restored
            .transcript
            .append("agent", &"Later history\n".repeat(40));
        let later = render(&mut restored, 100, 24);
        assert!(!later.contains("Worked for"), "{later}");
        restored.transcript.move_by(-1000);
        assert!(render(&mut restored, 100, 24).contains(&expected));
        for (width, height) in [(40, 12), (8, 5), (1, 1)] {
            render(&mut restored, width, height);
        }
    }
    for (seconds, duration) in [(0, "0s"), (59, "59s"), (60, "1m 0s"), (3661, "1h 1m 1s")] {
        for (outcome, label) in [
            ("completed", "Worked for"),
            ("stopped", "Stopped after"),
            ("failed", "Failed after"),
        ] {
            let activity: crate::activity::TurnActivity = serde_json::from_value(json!({
                "startedAtUnixMilli":completed - seconds * 1000,
                "completedAtUnixMilli":completed, "outcome":outcome
            }))
            .unwrap();
            assert!(
                activity
                    .completion(completed)
                    .unwrap()
                    .starts_with(&format!("{label} {duration} •"))
            );
        }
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
    assert!(app.warnings.open);
    let error_screen = render(&mut app, 80, 24);
    assert!(error_screen.contains("provider failed"));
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

#[test]
fn durable_provider_errors_render_in_history_without_opening_warnings() {
    let mut app = App::default();
    apply(
        &mut app,
        json!({"type":"snapshot", "status":"error", "error":"provider request failed: 401 Unauthorized",
            "errorInHistory":true, "entries":[{"kind":"turn_failed", "id":"turn-401",
                "status":"failed", "text":"provider request failed: 401 Unauthorized"}]}),
    );

    assert!(!app.warnings.open);
    assert_eq!(app.warnings.len(), 0);
    let screen = render(&mut app, 100, 24);
    assert!(screen.contains("401 Unauthorized"), "{screen}");
    assert!(!screen.contains("Warnings"), "{screen}");
}

#[tokio::test]
async fn inbox_renders_queued_requests_without_blocking_the_composer() {
    let rpc = Rpc::new("http://127.0.0.1:1".into()).unwrap();
    let (tx, mut rx) = mpsc::channel(8);
    for theme in Theme::ALL {
        let mut app = App {
            theme,
            ..App::default()
        };
        apply(
            &mut app,
            json!({
                "type":"snapshot", "status":"running", "entries":[],
                "activity":{"turnId":"turn-1", "startedAtUnixMilli":1, "phase":"thinking"},
                "inbox":{"total":3, "items":[
                    {"kind":"message", "text":"先检查实现 👩‍💻"},
                    {"kind":"compact"},
                    {"kind":"message", "text":"继续执行"}
                ]}
            }),
        );
        let screen = render(&mut app, 100, 30);
        let queued = screen.find("Inbox · 3 queued").unwrap();
        let first = screen.find('先').unwrap();
        let compact = screen.find("› /compact").unwrap();
        let last = screen.find('继').unwrap();
        assert!(queued < first && first < compact && compact < last);
        let working = screen.find("Working (").unwrap();
        assert!(last < working, "{screen}");
        assert!(app.transcript.is_empty());
        for (width, height) in [(40, 12), (10, 5), (1, 1), (80, 24)] {
            render(&mut app, width, height);
        }
        for character in "next task".chars() {
            input::handle_key(
                &mut app,
                KeyCode::Char(character).into(),
                &rpc,
                "fixture",
                &tx,
            );
        }
        assert_eq!(app.editor.text, "next task");
        input::handle_key(&mut app, KeyCode::Enter.into(), &rpc, "fixture", &tx);
        assert!(app.editor.text.is_empty());
        let update = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(update, Update::Action {
            method: RpcMethod::SendMessage, draft: Some(draft), ..
        } if draft == "next task"));
        apply(
            &mut app,
            json!({
                "type":"snapshot", "status":"idle", "entries":[],
                "inbox":{"total":0, "items":[]}
            }),
        );
        assert!(!render(&mut app, 100, 30).contains("Inbox"));
    }
}

#[tokio::test]
async fn compact_items_track_status_and_reveal_markdown_without_duplicate_output() {
    let rpc = Rpc::new("http://127.0.0.1:1".into()).unwrap();
    let (tx, mut rx) = mpsc::channel(8);
    let mut command_app = App::default();
    for command in ["/compact", "/cmpct"] {
        command_app.editor.replace(command.into());
        input::handle_key(
            &mut command_app,
            KeyCode::Enter.into(),
            &rpc,
            "fixture",
            &tx,
        );
        assert!(command_app.editor.text.is_empty());
        assert!(command_app.history.is_empty());
        assert!(command_app.transcript.is_empty());
        let update = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(update,
            Update::Action {
                method: RpcMethod::CompactSession,
                session,
                draft: None,
                ..
            } if session == "fixture"
        ));
    }
    command_app.editor.replace("/compact unexpected".into());
    input::handle_key(
        &mut command_app,
        KeyCode::Enter.into(),
        &rpc,
        "fixture",
        &tx,
    );
    assert_eq!(command_app.editor.text, "/compact unexpected");
    assert!(command_app.notice.contains("/compact"));
    assert!(rx.try_recv().is_err());
    let summary = "# Continuation\n\n**Preserve** `src/main.rs`\n\n- Finish the task\n\n| File | State |\n| --- | --- |\n| main.rs | Ready |\n\n```rust\nlet ready = true;\n```";
    for theme in Theme::ALL {
        for width in [100, 32] {
            let mut app = App {
                theme,
                ..App::default()
            };
            let assert_compact_background = |app: &mut App| {
                let palette = app.visible_palette();
                let mut terminal = Terminal::new(TestBackend::new(width, 60)).unwrap();
                terminal.draw(|frame| view::draw(frame, app)).unwrap();
                let buffer = terminal.backend().buffer();
                let cards = app
                    .item_interaction
                    .regions
                    .iter()
                    .filter(|region| matches!(region.id, crate::transcript::ItemId::Compact(_)))
                    .collect::<Vec<_>>();
                assert!(!cards.is_empty());
                for card in cards {
                    assert_eq!(card.body.x, 0);
                    assert_eq!(card.body.width, width);
                    assert!(card.body.height >= 3);
                    assert!((0..width).all(|x| buffer[(x, card.body.y)].symbol() == " "));
                    assert!(
                        (0..width).all(|x| buffer[(x, card.body.bottom() - 1)].symbol() == " ")
                    );
                    for y in card.body.y..card.body.bottom() {
                        for x in 0..width {
                            assert_eq!(
                                buffer[(x, y)].bg,
                                palette.input().bg.unwrap(),
                                "{theme:?} compact background at ({x}, {y})"
                            );
                        }
                    }
                    assert_eq!(buffer[(0, card.body.bottom())].bg, palette.bg);
                }
            };
            let pending = json!({
                "type":"snapshot", "status":"running", "entries":[],
                "compactions":[{"id":"compact-1", "status":"pending"}],
                "activity":{"compactId":"compact-1", "startedAtUnixMilli":1, "phase":"compacting"}
            });
            apply(&mut app, pending.clone());
            apply(&mut app, pending);
            let screen = render(&mut app, width, 60);
            assert!(screen.contains("⠋ Compacting"), "{screen}");
            assert_compact_background(&mut app);
            let now = std::time::Instant::now();
            assert!(!app.transcript.tick(now));
            assert!(!app.transcript.tick(now + Duration::from_millis(40)));
            assert!(app.transcript.tick(now + Duration::from_millis(80)));
            let animated = render(&mut app, width, 60);
            assert!(animated.contains("⠙ Compacting"), "{animated}");
            assert_compact_background(&mut app);
            let normalize_activity = |screen: &str| {
                screen
                    .lines()
                    .map(|line| {
                        if line.contains("Working (") {
                            "Working (elapsed)"
                        } else {
                            line
                        }
                    })
                    .collect::<Vec<_>>()
                    .join("\n")
            };
            assert_eq!(
                normalize_activity(&screen.replace('⠋', "⠙")),
                normalize_activity(&animated)
            );
            assert!(!screen.contains("Summary"));
            assert_eq!(app.item_interaction.regions.len(), 1);
            assert!(!app.item_interaction.regions[0].expandable);
            assert!(
                app.activity
                    .content_at(1000, false, false)
                    .unwrap()
                    .contains("Compacting")
            );

            let completed = json!({
                "type":"snapshot", "status":"idle", "compactions":[],
                "activity":{"compactId":"compact-1", "startedAtUnixMilli":1, "completedAtUnixMilli":1000, "outcome":"completed"},
                "entries":[
                    {"kind":"summary", "id":"summary-1", "compactId":"compact-1", "text":summary},
                    {"kind":"assistant", "id":"answer", "text":"RESPONSE"}
                ]
            });
            apply(&mut app, completed.clone());
            apply(&mut app, completed.clone());
            let collapsed = render(&mut app, width, 60);
            assert_eq!(collapsed.matches("• Compacted").count(), 1);
            assert_compact_background(&mut app);
            assert!(!collapsed.contains("Compacting"));
            assert!(!collapsed.contains("Working ("));
            assert!(
                !app.transcript
                    .tick(std::time::Instant::now() + Duration::from_secs(1))
            );
            assert!(!collapsed.contains("Continuation"));
            assert!(!collapsed.contains("Summary"));
            assert!(collapsed.find("Compacted").unwrap() < collapsed.find("RESPONSE").unwrap());

            let region = app.item_interaction.regions[0].clone();
            for kind in [
                MouseEventKind::Down(MouseButton::Left),
                MouseEventKind::Up(MouseButton::Left),
            ] {
                input::handle_mouse(
                    &mut app,
                    MouseEvent {
                        kind,
                        column: region.body.x,
                        row: region.body.y,
                        modifiers: KeyModifiers::NONE,
                    },
                    &rpc,
                    "fixture",
                    &tx,
                );
            }
            let expanded = render(&mut app, width, 60);
            assert!(expanded.contains("Summary"), "{expanded}");
            assert!(expanded.contains("Continuation"));
            assert!(!expanded.contains("# Continuation"));
            assert!(!expanded.contains("**Preserve**"));
            assert!(!expanded.contains("`src/main.rs`"));
            assert!(expanded.contains("File: main.rs"));
            assert!(expanded.contains("let ready = true;"));
            assert!(app.item_interaction.regions[0].expanded);
            assert_compact_background(&mut app);

            let mut terminal = Terminal::new(TestBackend::new(width, 60)).unwrap();
            let frame = terminal.draw(|frame| view::draw(frame, &mut app)).unwrap();
            let heading_y = expanded
                .lines()
                .position(|line| line.contains("Continuation"))
                .unwrap() as u16;
            assert_eq!(
                frame.buffer[(2, heading_y)].fg,
                theme.palette().markdown.headings[0]
            );
            assert_eq!(frame.buffer[(0, heading_y)].bg, theme.palette().panel);

            input::handle_key(
                &mut app,
                KeyEvent::new(KeyCode::Char('o'), KeyModifiers::CONTROL),
                &rpc,
                "fixture",
                &tx,
            );
            assert_eq!(render(&mut app, width, 60), collapsed);

            let mut resumed = App {
                theme,
                ..App::default()
            };
            apply(&mut resumed, completed);
            assert_eq!(render(&mut resumed, width, 60), collapsed);
            assert_compact_background(&mut resumed);
            // Sessions from older daemons still carry summary entries without compactId.
            apply(
                &mut resumed,
                json!({"type":"snapshot", "status":"idle", "entries":[
                    {"kind":"summary", "id":"legacy", "text":summary}
                ]}),
            );
            assert_eq!(
                render(&mut resumed, width, 60)
                    .matches("• Compacted")
                    .count(),
                2
            );
            for size in [(8, 14), (1, 5)] {
                render(&mut resumed, size.0, size.1);
            }
        }
    }
    assert!(rx.try_recv().is_err());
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
            let block = app.item_interaction.regions[0].body;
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
            let reply_y = (0..height)
                .find(|y| {
                    (0..width)
                        .map(|x| buffer[(x, *y)].symbol())
                        .collect::<String>()
                        .contains("RESP")
                })
                .unwrap();
            let reply_x = (0..width)
                .find(|x| buffer[(*x, reply_y)].symbol() == "R")
                .unwrap();
            assert_eq!(buffer[(reply_x, reply_y)].fg, theme.palette().text);
            assert_ne!(theme.palette().muted, theme.palette().text);
            input::handle_mouse(
                &mut app,
                mouse(MouseEventKind::Down(MouseButton::Left), point),
                &rpc,
                "fixture",
                &tx,
            );
            input::handle_mouse(
                &mut app,
                mouse(MouseEventKind::Up(MouseButton::Left), point),
                &rpc,
                "fixture",
                &tx,
            );
            render(&mut app, width, height);
            assert!(app.item_interaction.regions[0].expanded);
            input::handle_mouse(
                &mut app,
                mouse(MouseEventKind::Moved, (0, height - 1)),
                &rpc,
                "fixture",
                &tx,
            );
            app.transcript.move_by(30);
            let frame = terminal.draw(|frame| view::draw(frame, &mut app)).unwrap();
            let block = app.item_interaction.regions[0].body;
            assert!(app.item_interaction.regions[0].expanded);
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
            input::handle_mouse(
                &mut app,
                mouse(MouseEventKind::Up(MouseButton::Left), point),
                &rpc,
                "fixture",
                &tx,
            );
            let collapsed = render(&mut app, width, height);
            assert!(collapsed.contains("•"));
            assert!(!collapsed.contains("Show more") && !collapsed.contains("Hide"));
            assert!(!app.item_interaction.regions[0].expanded);
            let block = app.item_interaction.regions[0].body;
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
            assert!(!app.item_interaction.regions[0].expanded);
            // Geometry is rebuilt after resizing, so the new header is also clickable.
            render(&mut app, width / 2, height);
            let block = app.item_interaction.regions[0].body;
            input::handle_mouse(
                &mut app,
                mouse(MouseEventKind::Down(MouseButton::Left), (block.x, block.y)),
                &rpc,
                "fixture",
                &tx,
            );
            input::handle_mouse(
                &mut app,
                mouse(MouseEventKind::Up(MouseButton::Left), (block.x, block.y)),
                &rpc,
                "fixture",
                &tx,
            );
            render(&mut app, width / 2, height);
            assert!(app.item_interaction.regions[0].expanded);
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
            .item_interaction
            .regions
            .iter()
            .find(|region| region.id == crate::transcript::ItemId::Tool("r".into()))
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
            .item_interaction
            .regions
            .iter()
            .find(|region| region.id == crate::transcript::ItemId::Tool("r".into()))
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
        input::handle_mouse(
            &mut app,
            MouseEvent {
                kind: MouseEventKind::Up(MouseButton::Left),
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
            .item_interaction
            .regions
            .iter()
            .find(|region| region.id == crate::transcript::ItemId::Tool("r".into()))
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
        input::handle_mouse(
            &mut app,
            MouseEvent {
                kind: MouseEventKind::Up(MouseButton::Left),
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
            .item_interaction
            .regions
            .iter()
            .find(|region| region.id == crate::transcript::ItemId::Tool("r".into()))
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
        input::handle_mouse(
            &mut app,
            MouseEvent {
                kind: MouseEventKind::Up(MouseButton::Left),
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
            assert_eq!(method, RpcMethod::GetTranscript);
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
        session_id: "saved-parser".into(),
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
        let row = screen
            .lines()
            .find(|line| line.contains("Improve parser"))
            .unwrap();
        assert_eq!(
            row.chars().position(|ch| ch == 'I').unwrap()
                - row.chars().position(|ch| ch == '›').unwrap(),
            2,
            "{row}"
        );
        assert!(!row.contains("●"), "{row}");
        assert!(!row.contains('│'), "{row}");
        assert!(!screen.contains("What are we building?"));
        for (width, height) in [(80, 24), (40, 12), (10, 5), (1, 1)] {
            render(&mut app, width, height);
        }
    }
    input::handle_key(&mut app, KeyCode::Tab.into(), &rpc, "", &tx);
    assert_eq!(app.editor.text, "saved-parser");
    assert_eq!(app.menu().unwrap().1[0].value, "saved-parser");
    app.warn(
        RpcMethod::ListSessions.as_str(),
        "Fixture connection failure",
    );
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
            assert_eq!(method, RpcMethod::GetTranscript);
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

#[tokio::test]
async fn drag_selection_copies_unicode_without_prefixes_and_preserves_tool_clicks() {
    let rpc = Rpc::new("http://127.0.0.1:1".into()).unwrap();
    let (tx, mut rx) = mpsc::channel(8);
    for theme in Theme::ALL {
        for reverse in [false, true] {
            let mut app = App {
                theme,
                ..App::default()
            };
            app.editor.replace("draft input".into());
            app.transcript
                .append("agent", "alpha 中文 👩‍💻 é omega\nsecond line");
            let screen = render(&mut app, 80, 24);
            let first_y = screen
                .lines()
                .position(|line| line.contains("alpha"))
                .unwrap() as u16;
            let mut points = [(2, first_y), (12, first_y + 1)];
            if reverse {
                points.reverse();
            }
            for (kind, (column, row)) in [
                (MouseEventKind::Down(MouseButton::Left), points[0]),
                (MouseEventKind::Drag(MouseButton::Left), points[1]),
                (MouseEventKind::Up(MouseButton::Left), points[1]),
            ] {
                input::handle_mouse(
                    &mut app,
                    MouseEvent {
                        kind,
                        column,
                        row,
                        modifiers: KeyModifiers::NONE,
                    },
                    &rpc,
                    "fixture",
                    &tx,
                );
            }
            let expected = "alpha 中文 👩‍💻 é omega\nsecond line";
            assert_eq!(app.selection.text().as_deref(), Some(expected));
            let mut terminal = Terminal::new(TestBackend::new(80, 24)).unwrap();
            terminal.draw(|frame| view::draw(frame, &mut app)).unwrap();
            let buffer = terminal.backend().buffer();
            assert_eq!(buffer[(2, first_y)].bg, theme.palette().selection);
            assert_eq!(buffer[(0, first_y)].bg, theme.palette().bg);
            for modifiers in [
                KeyModifiers::CONTROL,
                KeyModifiers::CONTROL | KeyModifiers::SHIFT,
                KeyModifiers::SUPER,
            ] {
                input::handle_key(
                    &mut app,
                    KeyEvent::new(KeyCode::Char('c'), modifiers),
                    &rpc,
                    "fixture",
                    &tx,
                );
                assert_eq!(app.pending_copy.take().as_deref(), Some(expected));
                assert!(rx.try_recv().is_err());
            }
            input::handle_key(&mut app, KeyEvent::from(KeyCode::Esc), &rpc, "fixture", &tx);
            assert!(!app.selection.has_text());
            assert_eq!(app.editor.text, "draft input");
            assert!(rx.try_recv().is_err());
        }
    }
    let mut app = App::default();
    app.layout.copy_on_select = true;
    app.transcript
        .tool_call("tool", "read_file", json!({"path":"test.rs"}));
    app.transcript.tool_result(
        "tool",
        "success",
        &json!({"text":"first output\nsecond output"}).to_string(),
    );
    render(&mut app, 80, 24);
    let block = app.item_interaction.regions[0].body;
    for (kind, column) in [
        (MouseEventKind::Down(MouseButton::Left), block.x),
        (MouseEventKind::Drag(MouseButton::Left), block.x + 8),
        (MouseEventKind::Up(MouseButton::Left), block.x + 8),
    ] {
        input::handle_mouse(
            &mut app,
            MouseEvent {
                kind,
                column,
                row: block.y,
                modifiers: KeyModifiers::NONE,
            },
            &rpc,
            "fixture",
            &tx,
        );
    }
    assert!(app.pending_copy.take().is_some());
    render(&mut app, 80, 24);
    assert!(!app.item_interaction.regions[0].expanded);
}

#[tokio::test]
async fn selection_refreshes_selected_rows_during_streaming() {
    let rpc = Rpc::new("http://127.0.0.1:1".into()).unwrap();
    let (tx, _rx) = mpsc::channel(8);
    let mut app = App::default();
    app.transcript.stream_delta("answer", "1", "first");
    let screen = render(&mut app, 80, 24);
    let row = screen
        .lines()
        .position(|line| line.contains("first"))
        .unwrap() as u16;
    for (kind, column) in [
        (MouseEventKind::Down(MouseButton::Left), 2),
        (MouseEventKind::Drag(MouseButton::Left), 14),
        (MouseEventKind::Up(MouseButton::Left), 14),
    ] {
        input::handle_mouse(
            &mut app,
            MouseEvent {
                kind,
                column,
                row,
                modifiers: KeyModifiers::NONE,
            },
            &rpc,
            "fixture",
            &tx,
        );
    }
    assert_eq!(app.selection.text().as_deref(), Some("first"));
    render(&mut app, 80, 24);
    app.transcript.stream_delta("answer", "1", " updated");
    render(&mut app, 80, 24);
    input::handle_key(
        &mut app,
        KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL),
        &rpc,
        "fixture",
        &tx,
    );
    assert_eq!(app.pending_copy.as_deref(), Some("first updated"));
}

#[tokio::test]
async fn selection_survives_scrolling_and_clears_after_reflow() {
    let rpc = Rpc::new("http://127.0.0.1:1".into()).unwrap();
    let (tx, _rx) = mpsc::channel(8);
    let mut app = App::default();
    app.transcript.append(
        "agent",
        &(0..60)
            .map(|row| format!("row_{row:03}"))
            .collect::<Vec<_>>()
            .join("\n"),
    );
    let screen = render(&mut app, 40, 20);
    let y = screen
        .lines()
        .position(|line| line.contains("row_000"))
        .unwrap() as u16;
    input::handle_mouse(
        &mut app,
        MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: 2,
            row: y,
            modifiers: KeyModifiers::NONE,
        },
        &rpc,
        "fixture",
        &tx,
    );
    for _ in 0..2 {
        input::handle_mouse(
            &mut app,
            MouseEvent {
                kind: MouseEventKind::ScrollDown,
                column: 10,
                row: y,
                modifiers: KeyModifiers::NONE,
            },
            &rpc,
            "fixture",
            &tx,
        );
        render(&mut app, 40, 20);
    }
    let screen = render(&mut app, 40, 20);
    let y = screen
        .lines()
        .position(|line| line.contains("row_008"))
        .unwrap() as u16;
    for kind in [
        MouseEventKind::Drag(MouseButton::Left),
        MouseEventKind::Up(MouseButton::Left),
    ] {
        input::handle_mouse(
            &mut app,
            MouseEvent {
                kind,
                column: 8,
                row: y,
                modifiers: KeyModifiers::NONE,
            },
            &rpc,
            "fixture",
            &tx,
        );
    }
    assert_eq!(
        app.selection.text(),
        Some(
            (0..=8)
                .map(|row| format!("row_{row:03}"))
                .collect::<Vec<_>>()
                .join("\n")
        )
    );
    render(&mut app, 24, 20);
    assert!(!app.selection.has_text());
}

#[tokio::test]
async fn settings_selector_persists_configuration_and_applies_changes_immediately() {
    assert_eq!(TuiConfig::default().startup_session, StartupSession::New);
    let directory = std::env::temp_dir().join(format!("twilight-settings-{}", input_id()));
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join("config.json");
    std::fs::write(
        &path,
        serde_json::to_vec(
            &json!({"model":"keep-model", "base_url":"${PROVIDER_URL}", "key":"${PROVIDER_KEY}"}),
        )
        .unwrap(),
    )
    .unwrap();
    let mut app = App {
        config_file: Some(crate::config::ConfigFile::new(Some(path.clone())).unwrap()),
        ..App::default()
    };
    let rpc = Rpc::new("http://127.0.0.1:1".into()).unwrap();
    let (tx, mut rx) = mpsc::channel(8);
    app.editor.replace("/settings".into());
    submit(&mut app, &rpc, "fixture", &tx);
    assert_eq!(app.menu().unwrap().0, Menu::Settings);
    let screen = render(&mut app, 100, 24);
    assert!(screen.contains("Mouse selection") && screen.contains("Copy on selection"));
    app.editor.replace("/settings copy".into());
    app.menu_state.select(Some(0));
    assert!(menu_key(
        &mut app,
        KeyEvent::from(KeyCode::Enter),
        &rpc,
        "fixture",
        &tx
    ));
    assert_eq!(app.editor.text, "/settings copy_on_select ");
    assert_eq!(
        app.menu().unwrap().0,
        Menu::SettingValues(commands::Setting::CopyOnSelect)
    );
    for (key, value) in [
        ("copy_on_select", "on"),
        ("status_position", "top"),
        ("mouse_mode", "native"),
        ("startup_session", "resume_latest"),
        ("theme", "catppuccin-mocha"),
    ] {
        app.editor.replace(format!("/settings {key} {value}"));
        app.menu_dismissed = false;
        assert_eq!(app.menu().unwrap().1[0].value, value);
        assert!(menu_key(
            &mut app,
            KeyEvent::from(KeyCode::Enter),
            &rpc,
            "fixture",
            &tx
        ));
        assert!(app.editor.text.is_empty());
        assert!(app.notice.contains("Setting saved"));
    }
    assert!(rx.try_recv().is_err());
    assert_eq!(app.layout.mouse_mode, MouseMode::Native);
    assert_eq!(app.layout.status_position, StatusPosition::Top);
    assert_eq!(app.layout.startup_session, StartupSession::ResumeLatest);
    assert_eq!(app.theme, Theme::Catppuccin);
    let saved = crate::config::ConfigFile::new(Some(path.clone()))
        .unwrap()
        .load(false)
        .unwrap();
    assert_eq!(saved.model, "keep-model");
    assert_eq!(saved.base_url, "${PROVIDER_URL}");
    assert_eq!(saved.key, "${PROVIDER_KEY}");
    assert!(saved.tui.copy_on_select);
    assert_eq!(saved.tui.mouse_mode, MouseMode::Native);
    assert_eq!(saved.tui.status_position, StatusPosition::Top);
    assert_eq!(saved.tui.startup_session, StartupSession::ResumeLatest);
    assert_eq!(saved.tui.theme, Some(Theme::Catppuccin));
    app.editor.replace("/settings mouse_mode invalid".into());
    submit(&mut app, &rpc, "fixture", &tx);
    assert_eq!(app.layout.mouse_mode, MouseMode::Native);
    assert!(app.warnings.len() > 0);
    for theme in Theme::ALL {
        app.theme = theme;
        for (width, height) in [(100, 24), (40, 12), (1, 1)] {
            app.editor.replace("/settings ".into());
            render(&mut app, width, height);
            app.editor.replace("/settings mouse_mode ".into());
            render(&mut app, width, height);
        }
    }
    std::fs::remove_dir_all(directory).unwrap();
}
