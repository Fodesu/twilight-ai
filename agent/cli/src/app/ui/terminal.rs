use crossterm::{
    cursor::{DisableBlinking, SetCursorStyle},
    event,
    event::{Event, KeyCode, KeyModifiers},
    execute,
};
use std::{
    collections::VecDeque,
    io,
    time::{Duration, Instant},
};

const CURSOR_BLINK_INTERVAL: Duration = Duration::from_millis(500);
const BACKGROUND_QUERY_TIMEOUT: Duration = Duration::from_millis(250);

pub(super) struct BackgroundProbe {
    pub background: Option<(u8, u8, u8)>,
    pub pending_events: VecDeque<Event>,
}

pub(super) struct CursorBlink {
    pub visible: bool,
    next_toggle: Option<Instant>,
}

impl Default for CursorBlink {
    fn default() -> Self {
        Self {
            visible: true,
            next_toggle: None,
        }
    }
}

impl CursorBlink {
    pub fn reset(&mut self, now: Instant) {
        self.visible = true;
        self.next_toggle = Some(now + CURSOR_BLINK_INTERVAL);
    }

    pub fn tick(&mut self, focused: bool, now: Instant) -> bool {
        if !focused {
            self.next_toggle = None;
            self.visible = true;
            return false;
        }
        let Some(deadline) = self.next_toggle else {
            self.reset(now);
            return false;
        };
        if now < deadline {
            return false;
        }
        self.visible = !self.visible;
        self.next_toggle = Some(now + CURSOR_BLINK_INTERVAL);
        true
    }
}

/// Restores input modes on normal exit, RPC errors, and unwinding.
pub(super) struct InputModes {
    enhanced_keyboard: bool,
    mouse_mode: super::MouseMode,
}

impl InputModes {
    pub fn enter() -> io::Result<Self> {
        let mut modes = Self {
            enhanced_keyboard: false,
            mouse_mode: super::MouseMode::App,
        };
        execute!(
            io::stdout(),
            event::EnableBracketedPaste,
            event::EnableMouseCapture,
            DisableBlinking,
            SetCursorStyle::SteadyBlock
        )?;
        // Unsupported terminals ignore the progressive keyboard escape code.
        // Legacy transports still provide Ctrl+W and Ctrl+U editing sequences.
        modes.enhanced_keyboard = execute!(
            io::stdout(),
            event::PushKeyboardEnhancementFlags(
                event::KeyboardEnhancementFlags::DISAMBIGUATE_ESCAPE_CODES
            )
        )
        .is_ok();
        Ok(modes)
    }

    pub fn set_mouse_mode(&mut self, mode: super::MouseMode) -> io::Result<()> {
        if mode == self.mouse_mode {
            return Ok(());
        }
        match mode {
            super::MouseMode::App => execute!(io::stdout(), event::EnableMouseCapture)?,
            super::MouseMode::Native => execute!(io::stdout(), event::DisableMouseCapture)?,
        }
        self.mouse_mode = mode;
        Ok(())
    }

    pub fn probe_default_background(&self) -> io::Result<BackgroundProbe> {
        use std::io::Write;

        io::stdout().write_all(b"\x1b]11;?\x1b\\")?;
        io::stdout().flush()?;
        let deadline = Instant::now() + BACKGROUND_QUERY_TIMEOUT;
        let mut pending_events = VecDeque::new();
        let mut candidate = Vec::new();
        let mut background = None;

        while Instant::now() < deadline {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if !event::poll(remaining.min(Duration::from_millis(16)))? {
                continue;
            }
            let received = event::read()?;
            if candidate.is_empty() {
                if is_osc_start(&received) {
                    candidate.push(received);
                } else {
                    pending_events.push_back(received);
                }
                continue;
            }

            candidate.push(received);
            match inspect_osc_candidate(&candidate) {
                Candidate::Pending => {}
                Candidate::Matched(color) => {
                    background = Some(color);
                    candidate.clear();
                    break;
                }
                Candidate::Invalid => pending_events.extend(candidate.drain(..)),
            }
        }

        pending_events.extend(candidate);
        Ok(BackgroundProbe {
            background,
            pending_events,
        })
    }
}

enum Candidate {
    Pending,
    Matched((u8, u8, u8)),
    Invalid,
}

fn is_osc_start(event: &Event) -> bool {
    matches!(event, Event::Key(key) if key.code == KeyCode::Char(']') && key.modifiers.contains(KeyModifiers::ALT))
}

fn inspect_osc_candidate(events: &[Event]) -> Candidate {
    let Some(Event::Key(start)) = events.first() else {
        return Candidate::Invalid;
    };
    if start.code != KeyCode::Char(']') || !start.modifiers.contains(KeyModifiers::ALT) {
        return Candidate::Invalid;
    }

    let mut payload = String::new();
    for event in &events[1..] {
        let Event::Key(key) = event else {
            return Candidate::Invalid;
        };
        if key.code == KeyCode::Char('g') && key.modifiers.contains(KeyModifiers::CONTROL) {
            return parse_background_payload(&payload)
                .map_or(Candidate::Invalid, Candidate::Matched);
        }
        if key.code == KeyCode::Char('\\') && key.modifiers.contains(KeyModifiers::ALT) {
            return parse_background_payload(&payload)
                .map_or(Candidate::Invalid, Candidate::Matched);
        }
        let KeyCode::Char(character) = key.code else {
            return Candidate::Invalid;
        };
        payload.push(character);
        if !valid_background_prefix(&payload) {
            return Candidate::Invalid;
        }
    }
    Candidate::Pending
}

fn valid_background_prefix(payload: &str) -> bool {
    if "11;rgb:".starts_with(payload) {
        return true;
    }
    let Some(channels) = payload.strip_prefix("11;rgb:") else {
        return false;
    };
    channels.len() <= 14
        && channels
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() || byte == b'/')
}

fn parse_background_payload(payload: &str) -> Option<(u8, u8, u8)> {
    let channels = payload
        .strip_prefix("11;rgb:")?
        .split('/')
        .collect::<Vec<_>>();
    if channels.len() != 3 {
        return None;
    }
    let [red, green, blue] = channels.as_slice() else {
        return None;
    };
    Some((
        parse_channel(red)?,
        parse_channel(green)?,
        parse_channel(blue)?,
    ))
}

fn parse_channel(channel: &str) -> Option<u8> {
    if channel.is_empty() || channel.len() > 4 {
        return None;
    }
    let value = u32::from_str_radix(channel, 16).ok()?;
    let maximum = (1u32 << (channel.len() * 4)) - 1;
    Some(((value * 255 + maximum / 2) / maximum) as u8)
}

impl Drop for InputModes {
    fn drop(&mut self) {
        if self.enhanced_keyboard {
            let _ = execute!(io::stdout(), event::PopKeyboardEnhancementFlags);
        }
        let _ = execute!(
            io::stdout(),
            event::DisableBracketedPaste,
            event::DisableMouseCapture,
            SetCursorStyle::DefaultUserShape
        );
    }
}

#[cfg(test)]
mod tests {
    use super::{Candidate, inspect_osc_candidate, parse_background_payload};
    use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};

    #[test]
    fn parses_terminal_background_color_response() {
        assert_eq!(
            parse_background_payload("11;rgb:1e1e/1e1e/2e2e"),
            Some((30, 30, 46))
        );
        assert_eq!(
            parse_background_payload("11;rgb:fff/000/abc"),
            Some((255, 0, 171))
        );
        assert_eq!(parse_background_payload("11;rgb:bad"), None);
    }

    #[test]
    fn recognizes_osc_response_events_and_leaves_other_input_unmatched() {
        let mut events = vec![key(KeyCode::Char(']'), KeyModifiers::ALT)];
        events.extend("11;rgb:1e1e/1e1e/2e2e".chars().map(|character| {
            Event::Key(KeyEvent::new(KeyCode::Char(character), KeyModifiers::NONE))
        }));
        assert!(matches!(inspect_osc_candidate(&events), Candidate::Pending));
        events.push(key(KeyCode::Char('g'), KeyModifiers::CONTROL));
        assert!(matches!(
            inspect_osc_candidate(&events),
            Candidate::Matched((30, 30, 46))
        ));
        assert!(matches!(
            inspect_osc_candidate(&[key(KeyCode::Char('x'), KeyModifiers::NONE)]),
            Candidate::Invalid
        ));
    }

    fn key(code: KeyCode, modifiers: KeyModifiers) -> Event {
        Event::Key(KeyEvent::new(code, modifiers))
    }
}
