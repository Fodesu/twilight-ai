use ratatui::layout::{Constraint, Layout, Margin, Rect};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TuiConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub theme: Option<crate::theme::Theme>,
    pub status_position: StatusPosition,
    pub mouse_mode: MouseMode,
    pub copy_on_select: bool,
    pub startup_session: StartupSession,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StartupSession {
    #[default]
    New,
    ResumeLatest,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StatusPosition {
    Top,
    #[default]
    Bottom,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MouseMode {
    #[default]
    App,
    Native,
}

/// Named regions keep widgets independent of screen placement.
pub(super) struct ScreenLayout {
    pub transcript: Rect,
    pub approval: Rect,
    pub menu: Rect,
    pub activity: Rect,
    pub inbox: Rect,
    pub shells: Rect,
    pub editor: Rect,
    pub status: Rect,
    pub warnings: Rect,
}

impl ScreenLayout {
    pub fn new(
        screen: Rect,
        config: TuiConfig,
        input_lines: usize,
        menu_items: Option<usize>,
        approval_height: u16,
        activity_visible: bool,
        inbox_height: u16,
        shell_height: u16,
    ) -> Self {
        let area = screen;
        let status_height = area.height.min(2 + shell_height);
        let (status, body) = match config.status_position {
            StatusPosition::Top => {
                let rows =
                    Layout::vertical([Constraint::Length(status_height), Constraint::Min(0)])
                        .split(area);
                (rows[0], rows[1])
            }
            StatusPosition::Bottom => {
                let rows =
                    Layout::vertical([Constraint::Min(0), Constraint::Length(status_height)])
                        .split(area);
                (rows[1], rows[0])
            }
        };
        let menu_height = menu_items
            .map(|count| (count.clamp(1, 12) + 2) as u16)
            .unwrap_or(0)
            .min(area.height.saturating_sub(8));
        let rows = Layout::vertical([
            Constraint::Min(0),
            Constraint::Length(inbox_height),
            Constraint::Length(u16::from(activity_visible)),
            Constraint::Length(approval_height.min(body.height)),
            Constraint::Length(menu_height),
            Constraint::Length(if approval_height > 0 {
                0
            } else {
                (input_lines.clamp(1, 5) as u16 + 2).min(body.height)
            }),
        ])
        .split(body);
        let warning_width = area.width.min(90);
        let warning_height = area
            .height
            .saturating_sub(4)
            .max(3)
            .min(area.height)
            .min(20);
        Self {
            transcript: rows[0].inner(Margin::new(0, 1)),
            inbox: rows[1],
            activity: rows[2].inner(Margin::new(2, 0)),
            approval: rows[3].inner(Margin::new(1, 0)),
            menu: rows[4],
            editor: rows[5],
            // Expanded shell rows sit between metadata and the footer. The
            // compact shell indicator is drawn inline in the footer.
            shells: Rect::new(
                status.x + 1,
                status.y + 1,
                status.width.saturating_sub(2),
                shell_height.min(status.height.saturating_sub(2)),
            ),
            status: status.inner(Margin::new(1, 0)),
            warnings: Rect::new(
                area.x + area.width.saturating_sub(warning_width) / 2,
                area.y + area.height.saturating_sub(warning_height) / 2,
                warning_width,
                warning_height,
            ),
        }
    }
}
