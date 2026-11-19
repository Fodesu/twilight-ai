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
