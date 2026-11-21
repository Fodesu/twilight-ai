use ratatui::{
    buffer::Buffer,
    layout::{Position, Rect},
    style::Style,
    text::Span,
};
use std::collections::BTreeMap;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Point {
    row: usize,
    column: u16,
}

struct Cell {
    x: u16,
    width: u16,
    text: String,
}

#[derive(Default)]
pub(super) struct Selection {
    area: Rect,
    scroll: usize,
    width: u16,
    rows: BTreeMap<usize, Vec<Cell>>,
    anchor: Option<Point>,
    end: Option<Point>,
    pub dragging: bool,
}

impl Selection {
    pub fn clear(&mut self) {
        self.anchor = None;
        self.end = None;
        self.dragging = false;
        self.rows.clear();
    }

    pub fn capture(&mut self, buffer: &Buffer, area: Rect, regions: &[Rect], scroll: usize) {
        if area.width != self.width {
            self.clear();
        }
        self.width = area.width;
        self.area = area;
        self.scroll = scroll;
        if self.anchor.is_none() {
            self.rows.clear();
        } else {
            // Refresh visible rows as streamed content and tool layouts change.
            let end = scroll + usize::from(area.height);
            self.rows.retain(|row, _| *row < scroll || *row >= end);
        }
        for region in regions {
            let region = region.intersection(area);
            for y in region.y..region.bottom() {
                let row = scroll + usize::from(y - area.y);
                let mut cells = Vec::new();
                let mut x = region.x;
                while x < region.right() {
                    let text = buffer[(x, y)].symbol().to_owned();
                    let width = Span::raw(&text).width().max(1) as u16;
                    cells.push(Cell { x, width, text });
                    x = x.saturating_add(width);
                }
                self.rows.insert(row, cells);
            }
        }
    }

    fn point(&self, position: Position) -> Option<Point> {
        if self.area.is_empty() {
            return None;
        }
        let y = position.y.clamp(self.area.y, self.area.bottom() - 1);
        Some(Point {
            row: self.scroll + usize::from(y - self.area.y),
            column: position.x.clamp(self.area.x, self.area.right() - 1),
        })
    }

    pub fn begin(&mut self, position: Position) -> bool {
        if !self.area.contains(position) {
            self.clear();
            return false;
        }
        self.anchor = self.point(position);
        self.end = self.anchor;
        self.dragging = true;
        // Retain only the current viewport when starting a new selection.
        let end = self.scroll + usize::from(self.area.height);
        self.rows.retain(|row, _| *row >= self.scroll && *row < end);
        true
    }

    pub fn drag(&mut self, position: Position) -> isize {
        if !self.dragging {
            return 0;
        }
        self.end = self.point(position);
        if position.y < self.area.y {
            -1
        } else if position.y >= self.area.bottom() {
            1
        } else {
            0
        }
    }

    pub fn release(&mut self, position: Position) {
        if self.dragging {
            self.end = self.point(position);
        }
        self.dragging = false;
        if self.range().is_none() {
            self.anchor = None;
            self.end = None;
        }
    }

    fn range(&self) -> Option<(Point, Point)> {
        let (anchor, end) = (self.anchor?, self.end?);
        (anchor != end).then_some((anchor.min(end), anchor.max(end)))
    }

    pub fn has_text(&self) -> bool {
        self.range().is_some()
    }

    pub fn text(&self) -> Option<String> {
        let (start, end) = self.range()?;
        let lines = (start.row..=end.row)
            .map(|row| {
                self.rows
                    .get(&row)
                    .map(|cells| {
                        cells
                            .iter()
                            .filter(|cell| Self::includes(start, end, row, cell))
                            .map(|cell| cell.text.as_str())
                            .collect::<String>()
                            .trim_end()
                            .to_owned()
                    })
                    .unwrap_or_default()
            })
            .collect::<Vec<_>>();
        let text = lines.join("\n");
        (!text.is_empty()).then_some(text)
    }

    fn includes(start: Point, end: Point, row: usize, cell: &Cell) -> bool {
        (row > start.row || cell.x + cell.width > start.column)
            && (row < end.row || cell.x <= end.column)
    }

    pub fn highlight(&self, buffer: &mut Buffer, style: Style) {
        let Some((start, end)) = self.range() else {
            return;
        };
        for y in self.area.y..self.area.bottom() {
            let row = self.scroll + usize::from(y - self.area.y);
            if row < start.row || row > end.row {
                continue;
            }
            for cell in self.rows.get(&row).into_iter().flatten() {
                if Self::includes(start, end, row, cell) {
                    for x in cell.x..(cell.x + cell.width).min(self.area.right()) {
                        buffer[(x, y)].set_style(style);
                    }
                }
            }
        }
    }
}
