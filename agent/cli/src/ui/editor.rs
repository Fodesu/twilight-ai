use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use unicode_segmentation::UnicodeSegmentation;

#[derive(Default)]
pub(super) struct Editor {
    pub text: String,
    pub cursor: usize,
}

impl Editor {
    pub fn insert(&mut self, text: &str) {
        self.text.insert_str(self.cursor, text);
        self.cursor += text.len();
    }

    pub fn left(&mut self) {
        if let Some((index, _)) = self.text[..self.cursor].grapheme_indices(true).next_back() {
            self.cursor = index;
        }
    }

    pub fn right(&mut self) {
        if let Some(grapheme) = self.text[self.cursor..].graphemes(true).next() {
            self.cursor += grapheme.len();
        }
    }

    pub fn backspace(&mut self) {
        let end = self.cursor;
        self.left();
        self.text.replace_range(self.cursor..end, "");
    }

    pub fn delete(&mut self) {
        let start = self.cursor;
        self.right();
        self.text.replace_range(start..self.cursor, "");
        self.cursor = start;
    }

    pub fn replace(&mut self, text: String) {
        self.cursor = text.len();
        self.text = text;
    }

    fn line_start(&self) -> usize {
        self.text[..self.cursor].rfind('\n').map_or(0, |i| i + 1)
    }

    fn line_end(&self) -> usize {
        self.text[self.cursor..]
            .find('\n')
            .map_or(self.text.len(), |i| self.cursor + i)
    }

    fn delete_word_backward(&mut self) {
        let end = self.cursor;
        let prefix = self.text[..end].trim_end_matches(char::is_whitespace);
        self.cursor = prefix
            .split_word_bound_indices()
            .next_back()
            .map_or(0, |(index, _)| index);
        self.text.replace_range(self.cursor..end, "");
    }

    fn delete_to_line_start(&mut self) {
        let start = self.line_start();
        self.text.replace_range(start..self.cursor, "");
        self.cursor = start;
    }

    fn delete_to_line_end(&mut self) {
        self.text.replace_range(self.cursor..self.line_end(), "");
    }

    /// Returns whether the editor consumed the key, leaving submission,
    /// transcript navigation, and modal shortcuts to the application.
    pub fn handle_key(&mut self, key: KeyEvent) -> bool {
        let control = key.modifiers.contains(KeyModifiers::CONTROL);
        let alt = key.modifiers.contains(KeyModifiers::ALT);
        let command = key.modifiers.contains(KeyModifiers::SUPER);
        match key.code {
            KeyCode::Backspace if command => self.delete_to_line_start(),
            KeyCode::Delete if command => self.delete_to_line_end(),
            KeyCode::Backspace if control || alt => self.delete_word_backward(),
            KeyCode::Char('w') if control => self.delete_word_backward(),
            KeyCode::Char('u') if control => self.delete_to_line_start(),
            // Legacy terminals encode Ctrl+Backspace as BS (Ctrl+H).
            KeyCode::Char('h') if control => self.delete_word_backward(),
            KeyCode::Backspace => self.backspace(),
            KeyCode::Delete => self.delete(),
            KeyCode::Left => self.left(),
            KeyCode::Right => self.right(),
            KeyCode::Home if !control => self.cursor = self.line_start(),
            KeyCode::End if !control => self.cursor = self.line_end(),
            KeyCode::Enter if alt || key.modifiers.contains(KeyModifiers::SHIFT) => {
                self.insert("\n")
            }
            KeyCode::Char(character)
                if !key.modifiers.intersects(
                    KeyModifiers::CONTROL
                        | KeyModifiers::ALT
                        | KeyModifiers::SUPER
                        | KeyModifiers::META,
                ) =>
            {
                self.insert(&character.to_string())
            }
            _ => return false,
        }
        true
    }
}
