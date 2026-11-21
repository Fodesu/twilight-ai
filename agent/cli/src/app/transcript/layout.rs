use ratatui::layout::Rect;

#[derive(Clone, Copy)]
pub(super) enum MessagePrefix {
    User,
    Assistant,
    Activity,
    Completion,
    Failure,
}

impl MessagePrefix {
    pub fn symbol(self) -> &'static str {
        match self {
            Self::User => "›",
            Self::Assistant | Self::Activity => "•",
            Self::Completion => "",
            Self::Failure => "!",
        }
    }
}

pub(super) struct MessageLayout {
    pub prefix: Option<MessagePrefix>,
    pub content_x: u16,
    pub content_width: u16,
}

impl MessageLayout {
    pub fn new(width: u16, prefix: Option<MessagePrefix>) -> Self {
        let content_x = if prefix.is_some() {
            super::prefix_gutter(width)
        } else {
            0
        };
        Self {
            prefix: (content_x > 0).then_some(prefix).flatten(),
            content_x,
            content_width: width.saturating_sub(content_x).max(1),
        }
    }

    pub fn content_rect(&self, x: u16, y: u16, height: u16) -> Rect {
        Rect::new(x + self.content_x, y, self.content_width, height)
    }
}
