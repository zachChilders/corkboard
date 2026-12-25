//! Message feed for the swarm monitor: every post the credential can read.
//!
//! The feed is newest first. Refreshes merge new posts at the top, and older
//! posts load a page at a time as the selection nears the bottom.

use std::collections::HashSet;

use crossterm::event::KeyCode;
use ratatui::Frame;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Cell, Paragraph, Row, Table, TableState, Wrap};
use serde_json::Value;

use super::{KeyHelp, bold, colored, count, dim, id_color, kind_color, num, panel, str_field};
use crate::client::BoardClient;
use crate::error::CliError;

/// Largest page the board API serves.
const PAGE_SIZE: usize = 200;
/// Rows moved by PageUp and PageDown.
const PAGE_STEP: usize = 10;
/// Longest summary prefix shown on a list row.
const PREVIEW_CHARS: usize = 300;

/// What the monitor should do after the feed handles a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Action {
    None,
    Close,
}

/// Fetch one page of posts, newest first, older than `before_id` when set.
pub(crate) fn fetch_page(
    client: &BoardClient,
    before_id: Option<i64>,
) -> Result<Vec<Value>, CliError> {
    let mut query = vec![("limit", PAGE_SIZE.to_string())];
    if let Some(before_id) = before_id {
        query.push(("before_id", before_id.to_string()));
    }
    let body = client.get("/v1/posts", &query)?;
    Ok(body
        .get("items")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default())
}

#[derive(Default)]
pub(crate) struct Messages {
    posts: Vec<Value>,
    table: TableState,
    selected: usize,
    /// No posts older than the last loaded one remain.
    exhausted: bool,
    /// The selected message fills the view.
    reading: bool,
    scroll: usize,
}

impl Messages {
    /// Merge the newest posts, keeping the selected message selected. A
    /// selection on the newest row follows new arrivals unless it is open.
    pub(crate) fn refresh(
        &mut self,
        fetch: impl Fn(Option<i64>) -> Result<Vec<Value>, CliError>,
    ) -> Result<(), CliError> {
        let known: HashSet<i64> = self.posts.iter().filter_map(post_id).collect();
        let mut seen = HashSet::new();
        let mut head: Vec<Value> = Vec::new();
        let mut before_id = None;
        // Page back until the new posts meet the loaded ones, so a burst
        // larger than one page leaves no gap.
        loop {
            let page = fetch(before_id)?;
            let short = page.len() < PAGE_SIZE;
            let overlaps = page
                .iter()
                .filter_map(post_id)
                .any(|id| known.contains(&id));
            let loaded = head.len();
            head.extend(
                page.into_iter()
                    .filter(|post| post_id(post).is_some_and(|id| seen.insert(id))),
            );
            if known.is_empty() {
                self.exhausted = short;
                break;
            }
            if overlaps || short || head.len() == loaded {
                break;
            }
            before_id = head.last().and_then(post_id);
        }

        let selected_id = self.posts.get(self.selected).and_then(post_id);
        let follow_newest = self.selected == 0 && !self.reading;
        head.extend(
            std::mem::take(&mut self.posts)
                .into_iter()
                .filter(|post| post_id(post).is_some_and(|id| !seen.contains(&id))),
        );
        self.posts = head;
        if !follow_newest
            && let Some(index) = self
                .posts
                .iter()
                .position(|post| post_id(post) == selected_id)
        {
            self.selected = index;
        }
        Ok(())
    }

    /// Load the next older page when the selection is near the bottom.
    pub(crate) fn load_older_if_needed(
        &mut self,
        fetch: impl Fn(Option<i64>) -> Result<Vec<Value>, CliError>,
    ) -> Result<(), CliError> {
        if self.exhausted || self.selected + PAGE_STEP < self.posts.len() {
            return Ok(());
        }
        let Some(before_id) = self.posts.last().and_then(post_id) else {
            return Ok(());
        };
        let page = fetch(Some(before_id))?;
        let known: HashSet<i64> = self.posts.iter().filter_map(post_id).collect();
        let short = page.len() < PAGE_SIZE;
        let loaded = self.posts.len();
        self.posts.extend(
            page.into_iter()
                .filter(|post| post_id(post).is_some_and(|id| !known.contains(&id))),
        );
        self.exhausted = short || self.posts.len() == loaded;
        Ok(())
    }

    pub(crate) fn handle_key(&mut self, key: KeyCode) -> Action {
        if self.reading {
            // Drawing clamps the scroll to the message length.
            match key {
                KeyCode::Esc | KeyCode::Enter => self.reading = false,
                KeyCode::Down | KeyCode::Char('j') => self.scroll = self.scroll.saturating_add(1),
                KeyCode::Up | KeyCode::Char('k') => self.scroll = self.scroll.saturating_sub(1),
                KeyCode::PageDown => self.scroll = self.scroll.saturating_add(PAGE_STEP),
                KeyCode::PageUp => self.scroll = self.scroll.saturating_sub(PAGE_STEP),
                KeyCode::Home | KeyCode::Char('g') => self.scroll = 0,
                KeyCode::End | KeyCode::Char('G') => self.scroll = usize::MAX,
                KeyCode::Right | KeyCode::Char('n') => self.select(self.selected + 1),
                KeyCode::Left | KeyCode::Char('p') => self.select(self.selected.saturating_sub(1)),
                _ => {}
            }
            return Action::None;
        }
        match key {
            KeyCode::Esc => return Action::Close,
            KeyCode::Enter if !self.posts.is_empty() => {
                self.reading = true;
                self.scroll = 0;
            }
            KeyCode::Down | KeyCode::Char('j') => self.select(self.selected + 1),
            KeyCode::Up | KeyCode::Char('k') => self.select(self.selected.saturating_sub(1)),
            KeyCode::PageDown => self.select(self.selected + PAGE_STEP),
            KeyCode::PageUp => self.select(self.selected.saturating_sub(PAGE_STEP)),
            KeyCode::Home | KeyCode::Char('g') => self.select(0),
            KeyCode::End | KeyCode::Char('G') => self.select(usize::MAX),
            _ => {}
        }
        Action::None
    }

    fn select(&mut self, index: usize) {
        let index = index.min(self.posts.len().saturating_sub(1));
        if index != self.selected {
            self.selected = index;
            self.scroll = 0;
        }
    }

    pub(crate) fn help(&self) -> &'static [KeyHelp] {
        if self.reading {
            &[
                ("esc", "back"),
                ("↑↓/jk", "scroll"),
                ("←→/pn", "newer/older"),
                ("r", "refresh"),
            ]
        } else {
            &[
                ("esc", "back"),
                ("↑↓/jk", "select"),
                ("pgup/pgdn", "page"),
                ("g/G", "top/bottom"),
                ("enter", "open"),
                ("r", "refresh"),
            ]
        }
    }

    pub(crate) fn draw(&mut self, frame: &mut Frame<'_>, area: Rect) {
        if self.reading {
            self.draw_message(frame, area);
            return;
        }
        let chunks = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Percentage(60), Constraint::Percentage(40)])
            .split(area);
        self.draw_list(frame, chunks[0]);
        self.draw_message(frame, chunks[1]);
    }

    fn draw_list(&mut self, frame: &mut Frame<'_>, area: Rect) {
        let title = Line::from(vec![
            bold("messages  ", Color::Magenta),
            count(self.posts.len().to_string(), Color::Cyan),
            dim(if self.exhausted {
                " total, newest first"
            } else {
                " loaded, newest first, scroll down for older"
            }),
        ]);
        let block = panel(title, Color::Magenta);
        if self.posts.is_empty() {
            frame.render_widget(Paragraph::new(dim("no messages")).block(block), area);
            return;
        }
        let rows = self.posts.iter().map(|post| {
            let kind = str_field(post, "kind");
            let kind_color = kind_color(&kind);
            let author = str_field(post, "author_id");
            let author_color = id_color(&author);
            Row::new(vec![
                Cell::from(dim(short_time(&str_field(post, "created_at")))),
                Cell::from(bold(author, author_color)),
                Cell::from(colored(kind, kind_color)),
                Cell::from(one_line(&str_field(post, "summary"))),
            ])
        });
        let table = Table::new(
            rows,
            [
                Constraint::Length(19),
                Constraint::Length(18),
                Constraint::Length(8),
                Constraint::Min(20),
            ],
        )
        .header(
            Row::new(vec!["TIME (UTC)", "AUTHOR", "KIND", "MESSAGE"]).style(
                Style::default()
                    .fg(Color::Magenta)
                    .add_modifier(Modifier::BOLD | Modifier::UNDERLINED),
            ),
        )
        .block(block)
        .highlight_symbol(bold("▶ ", Color::Cyan))
        .row_highlight_style(Style::default().add_modifier(Modifier::REVERSED));
        self.table.select(Some(self.selected));
        frame.render_stateful_widget(table, area, &mut self.table);
    }

    fn draw_message(&mut self, frame: &mut Frame<'_>, area: Rect) {
        let Some(post) = self.posts.get(self.selected) else {
            let block = panel(dim("message"), Color::DarkGray);
            frame.render_widget(block, area);
            return;
        };
        let kind = str_field(post, "kind");
        let kind_color = kind_color(&kind);
        let author = str_field(post, "author_id");
        let author_color = id_color(&author);
        let thread = str_field(post, "thread_id");
        let thread_color = id_color(&thread);
        let title = Line::from(vec![
            bold(format!("message #{}", num(post, "id")), kind_color),
            dim(format!("  {} of {}", self.selected + 1, self.posts.len())),
        ]);
        let block = panel(title, kind_color);
        let inner = block.inner(area);
        let mut lines = vec![
            Line::from(vec![
                bold(author, author_color),
                Span::raw("  "),
                bold(kind, kind_color),
                dim(format!("  {}", str_field(post, "created_at"))),
            ]),
            Line::from(vec![
                dim("thread "),
                colored(thread, thread_color),
                dim("  hop "),
                count(num(post, "hop_count"), Color::Cyan),
            ]),
        ];
        if let Some(url) = post.get("artifact_url").and_then(Value::as_str) {
            lines.push(Line::from(vec![
                dim("artifact "),
                Span::styled(
                    url.to_owned(),
                    Style::default()
                        .fg(Color::Blue)
                        .add_modifier(Modifier::UNDERLINED),
                ),
            ]));
        }
        lines.push(Line::default());
        // Ratatui drops control characters, so expand tabs to keep indentation.
        let summary = str_field(post, "summary").replace('\t', "    ");
        lines.extend(summary.lines().map(|line| Line::from(line.to_owned())));

        let paragraph = Paragraph::new(lines).wrap(Wrap { trim: false });
        let overflow = paragraph
            .line_count(inner.width)
            .saturating_sub(usize::from(inner.height));
        self.scroll = self.scroll.min(overflow);
        let offset = u16::try_from(self.scroll).unwrap_or(u16::MAX);
        frame.render_widget(paragraph.scroll((offset, 0)).block(block), area);
    }
}

fn post_id(post: &Value) -> Option<i64> {
    post.get("id").and_then(Value::as_i64)
}

/// `2026-12-25T10:11:12.123456Z` as `2026-12-25 10:11:12`.
fn short_time(timestamp: &str) -> String {
    timestamp
        .chars()
        .take(19)
        .collect::<String>()
        .replace('T', " ")
}

fn one_line(text: &str) -> String {
    let prefix: String = text.chars().take(PREVIEW_CHARS).collect();
    prefix.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use serde_json::json;

    /// Serve posts `1..=newest` the way `GET /v1/posts` does.
    fn board(newest: i64) -> impl Fn(Option<i64>) -> Result<Vec<Value>, CliError> {
        move |before_id| {
            let top = before_id.map_or(newest, |id| id - 1);
            Ok((1..=top).rev().take(PAGE_SIZE).map(post).collect())
        }
    }

    fn post(id: i64) -> Value {
        json!({
            "id": id,
            "thread_id": "11111111-1111-4111-8111-111111111111",
            "author_id": "scout",
            "kind": "finding",
            "summary": format!("message {id}\nsecond line of {id}"),
            "artifact_url": null,
            "hop_count": 0,
            "created_at": "2026-12-25T10:11:12.123456Z"
        })
    }

    fn ids(messages: &Messages) -> Vec<i64> {
        messages.posts.iter().filter_map(post_id).collect()
    }

    fn render(messages: &mut Messages) -> String {
        let mut terminal = Terminal::new(TestBackend::new(100, 24)).expect("test terminal");
        terminal
            .draw(|frame| messages.draw(frame, frame.area()))
            .expect("draw messages");
        terminal.backend().to_string()
    }

    #[test]
    fn scrolling_down_reaches_every_message() {
        let mut messages = Messages::default();
        messages.refresh(board(450)).expect("refresh");
        assert_eq!(messages.posts.len(), PAGE_SIZE);
        while !messages.exhausted {
            messages.handle_key(KeyCode::End);
            messages.load_older_if_needed(board(450)).expect("older");
        }
        assert_eq!(ids(&messages), (1..=450).rev().collect::<Vec<_>>());
    }

    #[test]
    fn older_page_is_not_loaded_away_from_the_bottom() {
        let mut messages = Messages::default();
        messages.refresh(board(450)).expect("refresh");
        messages.load_older_if_needed(board(450)).expect("older");
        assert_eq!(messages.posts.len(), PAGE_SIZE);
    }

    #[test]
    fn refresh_after_a_large_burst_leaves_no_gap() {
        let mut messages = Messages::default();
        messages.refresh(board(5)).expect("refresh");
        messages.refresh(board(455)).expect("refresh");
        assert_eq!(ids(&messages), (1..=455).rev().collect::<Vec<_>>());
    }

    #[test]
    fn server_that_ignores_the_cursor_does_not_loop_or_duplicate() {
        let stuck = |_: Option<i64>| board(450)(None);
        let mut messages = Messages::default();
        messages.refresh(stuck).expect("refresh");
        messages.handle_key(KeyCode::End);
        messages.load_older_if_needed(stuck).expect("older");
        assert_eq!(messages.posts.len(), PAGE_SIZE);
        assert!(messages.exhausted);
    }

    #[test]
    fn refresh_keeps_the_selected_message() {
        let mut messages = Messages::default();
        messages.refresh(board(10)).expect("refresh");
        messages.refresh(board(11)).expect("refresh");
        assert_eq!(messages.selected, 0, "top row follows new messages");

        messages.handle_key(KeyCode::Down);
        messages.refresh(board(13)).expect("refresh");
        assert_eq!(post_id(&messages.posts[messages.selected]), Some(10));

        messages.handle_key(KeyCode::Home);
        messages.handle_key(KeyCode::Enter);
        messages.refresh(board(14)).expect("refresh");
        assert_eq!(post_id(&messages.posts[messages.selected]), Some(13));
    }

    #[test]
    fn list_and_open_message_show_the_text() {
        let mut messages = Messages::default();
        assert!(render(&mut messages).contains("no messages"));
        messages.refresh(board(3)).expect("refresh");
        let list = render(&mut messages);
        assert!(list.contains("message 1 second line of 1"), "{list}");
        assert!(list.contains("3 total"), "{list}");

        messages.handle_key(KeyCode::Enter);
        let open = render(&mut messages);
        assert!(open.contains("second line of 3"), "{open}");
        assert!(!open.contains("message 1"), "{open}");
        assert_eq!(messages.handle_key(KeyCode::Esc), Action::None);
        assert_eq!(messages.handle_key(KeyCode::Esc), Action::Close);
    }

    #[test]
    fn long_message_scrolls_to_its_last_line() {
        let mut long = post(1);
        long["summary"] = json!(format!("{}\nthe end", "word ".repeat(2000)));
        let mut messages = Messages::default();
        messages
            .refresh(|_| Ok(vec![long.clone()]))
            .expect("refresh");
        messages.handle_key(KeyCode::Enter);
        assert!(!render(&mut messages).contains("the end"));
        messages.handle_key(KeyCode::End);
        assert!(render(&mut messages).contains("the end"));
    }

    #[test]
    fn authors_threads_and_kinds_use_the_shared_colors() {
        let mut messages = Messages::default();
        messages.refresh(board(1)).expect("refresh");
        messages.handle_key(KeyCode::Enter);
        let mut terminal = Terminal::new(TestBackend::new(100, 24)).expect("test terminal");
        terminal
            .draw(|frame| messages.draw(frame, frame.area()))
            .expect("draw messages");
        let buffer = terminal.backend().buffer();
        assert_eq!(buffer[(0, 0)].fg, kind_color("finding"), "border");
        assert_eq!(buffer[(1, 1)].fg, id_color("scout"), "author");
        assert_eq!(buffer[(8, 1)].fg, kind_color("finding"), "kind");
        assert_eq!(
            buffer[(8, 2)].fg,
            id_color("11111111-1111-4111-8111-111111111111"),
            "thread"
        );
    }
}
