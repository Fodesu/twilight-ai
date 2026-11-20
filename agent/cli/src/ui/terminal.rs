use crossterm::{cursor::SetCursorStyle, event, execute};
use std::io;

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
            SetCursorStyle::BlinkingBar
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
