use crate::theme::Palette;
use ratatui::{
    Frame,
    layout::{Constraint, Layout, Position, Rect},
    style::{Style, Stylize},
    text::{Line, Span},
    widgets::{Block, Paragraph, Wrap},
};
use serde::Deserialize;
use serde_json::Value;
use std::time::{Duration, Instant};

const SPINNER_FRAMES: [&str; 10] = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];

#[derive(Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BackgroundShell {
    id: String,
    command: String,
    status: String,
    output: String,
    elapsed_seconds: u64,
    exit_code: Option<i32>,
}

#[derive(Default)]
pub(super) struct ShellPanel {
    items: Vec<BackgroundShell>,
    selected: usize,
    open: bool,
    details_open: bool,
    focused: bool,
    spinner_frame: usize,
    last_spinner_tick: Option<Instant>,
    hit_regions: Vec<(Rect, usize)>,
}

impl ShellPanel {
    pub fn has_running(&self) -> bool {
        self.items.iter().any(|item| item.status == "running")
    }

    pub fn is_open(&self) -> bool {
        self.open
    }

    pub fn is_focused(&self) -> bool {
        self.focused
    }

    pub fn compact_label(&self) -> String {
        let running = self
            .items
            .iter()
            .filter(|item| item.status == "running")
            .count();
        match running {
            0 => String::new(),
            1 => format!("{} 1 shell", self.spinner()),
            running => format!("{} {running} shells", self.spinner()),
        }
    }

    pub fn tick(&mut self, now: Instant) -> bool {
        if !self.items.iter().any(|item| item.status == "running") {
            self.last_spinner_tick = None;
            return false;
        }
        let Some(last) = self.last_spinner_tick else {
            self.last_spinner_tick = Some(now);
            return false;
        };
        if now.duration_since(last) < Duration::from_millis(100) {
            return false;
        }
        self.last_spinner_tick = Some(now);
        self.spinner_frame = (self.spinner_frame + 1) % SPINNER_FRAMES.len();
        true
    }

    fn spinner(&self) -> &'static str {
        SPINNER_FRAMES[self.spinner_frame]
    }

    pub fn sync(&mut self, value: &Value) {
        let next =
            serde_json::from_value::<Vec<BackgroundShell>>(value.clone()).unwrap_or_default();
        if next.iter().map(|item| &item.id).collect::<Vec<_>>()
            != self.items.iter().map(|item| &item.id).collect::<Vec<_>>()
        {
            self.selected = 0;
        }
        self.items = next;
        self.selected = self.selected.min(self.items.len().saturating_sub(1));
        if self.items.is_empty() {
            self.open = false;
            self.details_open = false;
        }
        if !self.has_running() {
            self.focused = false;
        }
    }

    pub fn desired_status_rows(&self, screen_height: u16) -> u16 {
        if self.items.is_empty() || !self.open {
            return 0;
        }
        let list_rows = self.items.len().min(5) as u16;
        let detail_height = if self.details_open { 4 } else { 0 };
        (list_rows + detail_height).min(screen_height.saturating_sub(10))
    }

    pub fn open_or_toggle_details(&mut self) -> bool {
        if self.items.is_empty() || (!self.has_running() && !self.open) {
            return false;
        }
        if self.open {
            self.details_open = !self.details_open;
        } else if self.focused {
            self.open = true;
            self.focused = false;
        } else {
            return false;
        }
        true
    }

    pub fn focus_from_composer(&mut self) -> bool {
        if !self.has_running() || self.open || self.focused {
            return false;
        }
        self.focused = true;
        true
    }

    pub fn return_to_composer(&mut self) -> bool {
        if !self.focused || self.open {
            return false;
        }
        self.focused = false;
        true
    }

    pub fn move_selection(&mut self, down: bool) {
        if !self.open || self.items.is_empty() {
            return;
        }
        self.selected = if down {
            (self.selected + 1) % self.items.len()
        } else {
            self.selected.checked_sub(1).unwrap_or(self.items.len() - 1)
        };
    }

    pub fn close(&mut self) -> bool {
        if self.details_open {
            self.details_open = false;
            true
        } else if self.open {
            self.open = false;
            self.focused = false;
            true
        } else {
            false
        }
    }

    /// Within the expanded list, clicking a row selects it and clicking the
    /// selected row toggles its output details.
    pub fn handle_click(&mut self, point: Position) -> bool {
        let Some((_, index)) = self
            .hit_regions
            .iter()
            .find(|(region, _)| region.contains(point))
            .copied()
        else {
            return false;
        };
        if self.selected == index {
            self.details_open = !self.details_open;
        } else {
            self.selected = index;
            self.details_open = false;
        }
        true
    }

    pub fn draw(&mut self, frame: &mut Frame, area: Rect, palette: Palette) {
        self.hit_regions.clear();
        if area.is_empty() || self.items.is_empty() || !self.open {
            return;
        }
        let list_rows = self.items.len().min(5) as u16;
        let rows = if self.details_open {
            Layout::vertical([
                Constraint::Length(list_rows),
                Constraint::Length(1),
                Constraint::Length(3),
            ])
            .split(area)
        } else {
            Layout::vertical([Constraint::Length(list_rows)]).split(area)
        };

        let start = self
            .selected
            .saturating_sub(list_rows.saturating_sub(1) as usize);
        let list_area = rows[0];
        for (row, (index, item)) in self
            .items
            .iter()
            .enumerate()
            .skip(start)
            .take(list_rows as usize)
            .enumerate()
        {
            let row_area = Rect::new(
                list_area.x,
                list_area.y.saturating_add(row as u16),
                list_area.width,
                1,
            );
            let selected = index == self.selected;
            self.hit_regions.push((row_area, index));
            let state = if item.status == "running" {
                format!("{} · {}", self.spinner(), elapsed(item.elapsed_seconds))
            } else {
                format!(
                    "exit {} · {}",
                    item.exit_code
                        .map(|code| code.to_string())
                        .unwrap_or_else(|| "?".into()),
                    elapsed(item.elapsed_seconds)
                )
            };
            let state_color = if item.status == "running" {
                palette.success
            } else {
                palette.muted
            };
            let line = Line::from(vec![
                Span::raw("• ")
                    .fg(if selected {
                        palette.selection_text
                    } else {
                        palette.accent
                    })
                    .bold(),
                Span::raw(item.command.as_str()).fg(if selected {
                    palette.selection_text
                } else {
                    palette.text
                }),
                Span::raw(" · ").fg(if selected {
                    palette.selection_text
                } else {
                    palette.muted
                }),
                Span::raw(state).fg(if selected {
                    palette.selection_text
                } else {
                    state_color
                }),
            ]);
            if selected {
                frame.render_widget(
                    Block::default().style(Style::new().bg(palette.selection)),
                    row_area,
                );
            }
            frame.render_widget(
                Paragraph::new(line).style(if selected {
                    Style::new().bg(palette.selection)
                } else {
                    Style::default()
                }),
                row_area,
            );
        }
        if self.details_open {
            let selected = &self.items[self.selected];
            let output = if selected.output.is_empty() {
                "Waiting for output…".to_owned()
            } else {
                selected
                    .output
                    .lines()
                    .rev()
                    .take(3)
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev()
                    .collect::<Vec<_>>()
                    .join("\n")
            };
            frame.render_widget(
                Paragraph::new(Line::from(vec![
                    Span::raw(if selected.status == "running" {
                        "Running"
                    } else {
                        "Finished"
                    })
                    .fg(if selected.status == "running" {
                        palette.success
                    } else {
                        palette.muted
                    })
                    .bold(),
                    Span::raw(format!(
                        "  {}  ·  {}",
                        selected.command,
                        elapsed(selected.elapsed_seconds)
                    ))
                    .fg(palette.muted),
                ])),
                rows[1],
            );
            frame.render_widget(
                Paragraph::new(output)
                    .style(Style::new().fg(palette.text))
                    .wrap(Wrap { trim: false }),
                rows[2],
            );
        }
    }
}

fn elapsed(seconds: u64) -> String {
    if seconds >= 60 {
        format!("{}m {}s", seconds / 60, seconds % 60)
    } else {
        format!("{}s", seconds)
    }
}
