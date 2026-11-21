//! A pending request owns its selection and submission state until the server resolves it.
//! Presentation follows Codex bottom_pane/approval_overlay.rs and its list selection view.
use crate::{theme::Palette, transcript::Transcript};
use crossterm::event::{
    KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
};
use ratatui::{
    Frame,
    layout::{Constraint, Layout, Position, Rect},
    style::{Style, Stylize},
    text::Line,
    widgets::{Block, Borders, List, ListItem, ListState, Padding, Paragraph, Wrap},
};
use serde_json::Value;

#[derive(Default)]
pub(super) struct ApprovalPane {
    request_id: Option<String>,
    pub submitted: bool,
    selection: ListState,
    question: &'static str,
    lines: Vec<String>,
    ends: Vec<usize>,
    width: u16,
    scroll: usize,
    detail_height: u16,
    choices: Vec<(Rect, usize)>,
}

impl ApprovalPane {
    pub fn sync(&mut self, request: Option<&Value>, transcript: &Transcript) {
        let id = request.map(|request| request["id"].as_str().unwrap_or_default());
        if self.request_id.as_deref() == id {
            return;
        }
        *self = Self::default();
        let Some(request) = request else { return };
        self.request_id = id.map(str::to_owned);
        self.selection.select(Some(0));
        let preview = transcript.approval_details(
            request["callId"].as_str().unwrap_or_default(),
            &request["payload"],
        );
        self.question = preview.question;
        // Bound each local Paragraph scroll while retaining the complete approval source.
        for line in preview.lines {
            let mut rest = line.as_str();
            loop {
                let mut end = rest.len().min(8192);
                while !rest.is_char_boundary(end) {
                    end -= 1;
                }
                self.lines.push(rest[..end].to_owned());
                rest = &rest[end..];
                if rest.is_empty() {
                    break;
                }
            }
        }
    }

    pub fn retry(&mut self, request_id: &str) {
        if self.request_id.as_deref() == Some(request_id) {
            self.submitted = false;
        }
    }

    fn measure(&mut self, width: u16) {
        let width = width.max(1);
        if self.width == width {
            return;
        }
        self.width = width;
        self.ends.clear();
        let mut rows = 0;
        for line in &self.lines {
            rows += Paragraph::new(line.as_str())
                .wrap(Wrap { trim: false })
                .line_count(width)
                .max(1);
            self.ends.push(rows);
        }
    }

    pub fn desired_height(&mut self, screen: Rect) -> u16 {
        let width = screen
            .width
            .saturating_sub(u16::from(screen.width > 50) * 2 + 2)
            .max(1);
        self.measure(width);
        let question = Paragraph::new(self.question)
            .wrap(Wrap { trim: false })
            .line_count(width)
            .min(2) as u16;
        question + self.ends.last().copied().unwrap_or(1).clamp(1, 8) as u16 + 8
    }

    pub fn handle_key(&mut self, key: KeyEvent) -> Option<bool> {
        if self.submitted {
            return None;
        }
        if key
            .modifiers
            .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT | KeyModifiers::SUPER)
        {
            return None;
        }
        match key.code {
            KeyCode::Up | KeyCode::BackTab => self.selection.select(Some(0)),
            KeyCode::Down => self.selection.select(Some(1)),
            KeyCode::Tab => self
                .selection
                .select(Some(1 - self.selection.selected().unwrap_or(0))),
            KeyCode::PageUp => self.scroll_by(-(self.detail_height.max(1) as isize)),
            KeyCode::PageDown => self.scroll_by(self.detail_height.max(1) as isize),
            KeyCode::Home => self.scroll = 0,
            KeyCode::End => self.scroll = self.ends.last().copied().unwrap_or(0),
            _ if key.kind != KeyEventKind::Press => {}
            KeyCode::Enter => return Some(self.selection.selected().unwrap_or(0) == 0),
            KeyCode::Char('y' | 'Y' | '1') => return Some(true),
            KeyCode::Char('n' | 'N' | '2') | KeyCode::Esc => return Some(false),
            _ => {}
        }
        None
    }

    fn scroll_by(&mut self, rows: isize) {
        self.scroll = self.scroll.saturating_add_signed(rows);
    }

    pub fn handle_mouse(&mut self, event: MouseEvent) -> (bool, Option<bool>) {
        let point = Position::new(event.column, event.row);
        let selected = self
            .choices
            .iter()
            .find(|(area, _)| area.contains(point))
            .map(|(_, index)| *index);
        match event.kind {
            MouseEventKind::ScrollUp => self.scroll_by(-3),
            MouseEventKind::ScrollDown => self.scroll_by(3),
            MouseEventKind::Moved if !self.submitted => {
                if let Some(index) = selected {
                    let changed = self.selection.selected() != Some(index);
                    self.selection.select(Some(index));
                    return (changed, None);
                }
                return (false, None);
            }
            MouseEventKind::Down(MouseButton::Left) if !self.submitted => {
                if let Some(index) = selected {
                    self.selection.select(Some(index));
                    return (true, Some(index == 0));
                }
                return (false, None);
            }
            _ => return (false, None),
        }
        (true, None)
    }

    pub fn draw(&mut self, frame: &mut Frame, area: Rect, palette: Palette, pending: usize) {
        self.choices.clear();
        let title = if pending > 1 {
            format!(" Approval required · {pending} pending ")
        } else {
            " Approval required ".into()
        };
        let block = Block::new()
            .borders(Borders::TOP)
            .border_style(Style::new().fg(palette.border))
            .style(Style::new().fg(palette.text).bg(palette.panel))
            .padding(Padding::new(1, 1, u16::from(area.height >= 6), 0))
            .title(title.fg(palette.warning));
        let inner = block.inner(area);
        frame.render_widget(block, area);
        self.measure(inner.width);
        let choices_height = inner.height.min(2);
        let hint_height = u16::from(inner.height >= 5);
        let question_height = (Paragraph::new(self.question)
            .wrap(Wrap { trim: false })
            .line_count(inner.width.max(1))
            .min(2) as u16)
            .min(
                inner
                    .height
                    .saturating_sub(choices_height + hint_height + 1),
            );
        let gap = u16::from(inner.height >= question_height + choices_height + hint_height + 4);
        let rows = Layout::vertical([
            Constraint::Length(question_height),
            Constraint::Length(gap),
            Constraint::Min(0),
            Constraint::Length(gap),
            Constraint::Length(choices_height),
            Constraint::Length(gap),
            Constraint::Length(hint_height),
        ])
        .split(inner);
        frame.render_widget(
            Paragraph::new(self.question)
                .bold()
                .wrap(Wrap { trim: false }),
            rows[0],
        );
        self.draw_details(frame, rows[2], palette);
        let items = ["1. Yes, allow once (y)", "2. No, reject (n / esc)"].map(ListItem::new);
        frame.render_stateful_widget(
            List::new(items).highlight_symbol("› ").highlight_style(
                Style::new()
                    .fg(palette.selection_text)
                    .bg(palette.selection)
                    .bold(),
            ),
            rows[4],
            &mut self.selection,
        );
        for row in 0..rows[4].height {
            let index = self.selection.offset() + row as usize;
            if index < 2 {
                self.choices.push((
                    Rect::new(rows[4].x, rows[4].y + row, rows[4].width, 1),
                    index,
                ));
            }
        }
        let hint = if self.submitted {
            "Submitting decision…"
        } else {
            "↑↓ choose · Enter confirm · Esc reject · PgUp/PgDn scroll details"
        };
        frame.render_widget(Paragraph::new(hint).fg(palette.muted), rows[6]);
    }

    fn draw_details(&mut self, frame: &mut Frame, area: Rect, palette: Palette) {
        self.detail_height = area.height;
        self.scroll = self.scroll.min(
            self.ends
                .last()
                .copied()
                .unwrap_or(0)
                .saturating_sub(area.height as usize),
        );
        let start = self.ends.partition_point(|end| *end <= self.scroll);
        let before = start.checked_sub(1).map(|i| self.ends[i]).unwrap_or(0);
        let end = self
            .ends
            .partition_point(|end| *end < self.scroll + area.height as usize)
            .saturating_add(1)
            .min(self.lines.len());
        let lines = self.lines[start..end]
            .iter()
            .map(|line| {
                let color = if line.starts_with("+ ") {
                    palette.success
                } else if line.starts_with("- ") {
                    palette.warning
                } else {
                    palette.text
                };
                Line::raw(line.clone()).fg(color)
            })
            .collect::<Vec<_>>();
        frame.render_widget(
            Paragraph::new(lines)
                .wrap(Wrap { trim: false })
                .scroll(((self.scroll - before) as u16, 0)),
            area,
        );
    }
}
