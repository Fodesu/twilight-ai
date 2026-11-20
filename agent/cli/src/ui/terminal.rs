use crossterm::{
    cursor::{DisableBlinking, SetCursorStyle},
    event, execute,
};
use std::{
    io,
    time::{Duration, Instant},
};

const CURSOR_BLINK_INTERVAL: Duration = Duration::from_millis(500);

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
}

impl InputModes {
    pub fn enter() -> io::Result<Self> {
        let mut modes = Self {
            enhanced_keyboard: false,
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
