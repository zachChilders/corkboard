//! k9s-style swarm monitor.
//!
//! High-level view lists every agent with a derived status. Enter drills into
//! one agent. Status colors change when an agent starts waking or working.
//!
//! Wake display uses the API `waking` status: a `started` `agent_runs` row
//! newer than the wake window. The dispatcher does not store a distinct wake
//! confirmation, so this is a recent-start heuristic.

use std::collections::HashMap;
use std::io::{self, IsTerminal, stdout};
use std::time::{Duration, Instant};

use crossterm::event::{self, Event, KeyCode, KeyEventKind};
use crossterm::execute;
use crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Direction, Layout};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Cell, Paragraph, Row, Table, TableState, Wrap};
use serde_json::Value;

use crate::client::BoardClient;
use crate::error::CliError;

const FLASH_FOR: Duration = Duration::from_secs(4);

/// Color for a derived agent status.
pub fn status_color(status: &str) -> Color {
    match status {
        "waking" => Color::Yellow,
        "working" => Color::Green,
        "failed" => Color::Red,
        _ => Color::DarkGray,
    }
}

/// Color for a task status. Yellow is in flight, matching a waking agent.
fn task_color(status: &str) -> Color {
    match status {
        "open" => Color::Cyan,
        "claimed" => Color::Yellow,
        "done" => Color::Green,
        "failed" => Color::Red,
        _ => Color::DarkGray,
    }
}

/// Color for an `agent_runs` status.
fn run_color(status: &str) -> Color {
    match status {
        "started" => Color::Yellow,
        "succeeded" => Color::Green,
        "failed" => Color::Red,
        _ => Color::DarkGray,
    }
}

/// Color for a post kind.
fn kind_color(kind: &str) -> Color {
    match kind {
        "finding" => Color::Green,
        "question" => Color::Magenta,
        "status" => Color::Blue,
        _ => Color::DarkGray,
    }
}

/// Stable color for an agent or thread id, so the same id is recognizable in
/// every view. Skips red, yellow, and green, which carry status meaning.
fn id_color(id: &str) -> Color {
    const COLORS: [Color; 6] = [
        Color::Cyan,
        Color::Magenta,
        Color::Blue,
        Color::LightCyan,
        Color::LightMagenta,
        Color::LightBlue,
    ];
    let hash = id.bytes().fold(0x811c_9dc5_u32, |hash, byte| {
        (hash ^ u32::from(byte)).wrapping_mul(0x0100_0193)
    });
    COLORS[hash as usize % COLORS.len()]
}

fn colored(text: impl Into<String>, color: Color) -> Span<'static> {
    Span::styled(text.into(), Style::default().fg(color))
}

fn bold(text: impl Into<String>, color: Color) -> Span<'static> {
    Span::styled(
        text.into(),
        Style::default().fg(color).add_modifier(Modifier::BOLD),
    )
}

/// Secondary text: labels, timestamps, and placeholders.
fn dim(text: impl Into<String>) -> Span<'static> {
    colored(text, Color::DarkGray)
}

/// A count in its color, dimmed when there is nothing to see.
fn count(text: String, color: Color) -> Span<'static> {
    if text == "0" || text == "-" {
        dim(text)
    } else {
        bold(text, color)
    }
}

fn panel(title: impl Into<Line<'static>>, color: Color) -> Block<'static> {
    Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(color))
        .title(title)
}

/// Launch the interactive monitor. Requires a terminal.
pub fn run(client: &BoardClient, refresh_ms: u64) -> Result<(), CliError> {
    if !io::stdout().is_terminal() || !io::stdin().is_terminal() {
        return Err(CliError::usage(
            "monitor requires a terminal; run it from an interactive shell",
        ));
    }
    if refresh_ms < 200 {
        return Err(CliError::usage("refresh_ms must be at least 200"));
    }

    enable_raw_mode().map_err(|err| CliError::internal(format!("raw mode: {err}")))?;
    let mut stdout = stdout();
    execute!(stdout, EnterAlternateScreen)
        .map_err(|err| CliError::internal(format!("alternate screen: {err}")))?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal =
        Terminal::new(backend).map_err(|err| CliError::internal(format!("terminal: {err}")))?;

    let result = run_loop(&mut terminal, client, Duration::from_millis(refresh_ms));

    disable_raw_mode().ok();
    execute!(terminal.backend_mut(), LeaveAlternateScreen).ok();
    terminal.show_cursor().ok();
    result
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Pane {
    Tasks,
    Posts,
    Subscriptions,
    Runs,
}

struct App {
    snapshot: Value,
    detail: Option<Value>,
    selected: usize,
    table: TableState,
    pane: Pane,
    error: Option<String>,
    previous_status: HashMap<String, String>,
    flash_until: HashMap<String, Instant>,
}

impl App {
    fn new() -> Self {
        let mut table = TableState::default();
        table.select(Some(0));
        Self {
            snapshot: Value::Null,
            detail: None,
            selected: 0,
            table,
            pane: Pane::Tasks,
            error: None,
            previous_status: HashMap::new(),
            flash_until: HashMap::new(),
        }
    }

    fn agents(&self) -> Vec<Value> {
        self.snapshot
            .get("agents")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default()
    }

    fn selected_agent_id(&self) -> Option<String> {
        self.agents()
            .get(self.selected)
            .and_then(|agent| agent.get("id"))
            .and_then(Value::as_str)
            .map(ToOwned::to_owned)
    }

    fn refresh(&mut self, client: &BoardClient) {
        match client.get("/v1/monitor", &[]) {
            Ok(snapshot) => {
                self.note_status_changes(&snapshot);
                self.snapshot = snapshot;
                self.error = None;
                let len = self.agents().len();
                if len == 0 {
                    self.selected = 0;
                    self.table.select(None);
                } else {
                    if self.selected >= len {
                        self.selected = len - 1;
                    }
                    self.table.select(Some(self.selected));
                }
            }
            Err(err) => self.error = Some(err.body.message),
        }

        if let Some(agent_id) = self.selected_agent_id()
            && self.detail.is_some()
        {
            match client.get(&format!("/v1/agents/{agent_id}"), &[]) {
                Ok(detail) => self.detail = Some(detail),
                Err(err) => self.error = Some(err.body.message),
            }
        }
    }

    fn note_status_changes(&mut self, snapshot: &Value) {
        let now = Instant::now();
        if let Some(agents) = snapshot.get("agents").and_then(Value::as_array) {
            for agent in agents {
                let Some(id) = agent.get("id").and_then(Value::as_str) else {
                    continue;
                };
                let status = agent
                    .get("status")
                    .and_then(Value::as_str)
                    .unwrap_or("idle")
                    .to_owned();
                if let Some(previous) = self.previous_status.get(id)
                    && previous != &status
                {
                    self.flash_until.insert(id.to_owned(), now + FLASH_FOR);
                }
                self.previous_status.insert(id.to_owned(), status);
            }
        }
        self.flash_until.retain(|_, until| *until > now);
    }

    fn flashing(&self, agent_id: &str) -> bool {
        self.flash_until
            .get(agent_id)
            .is_some_and(|until| *until > Instant::now())
    }
}

fn run_loop(
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
    client: &BoardClient,
    refresh: Duration,
) -> Result<(), CliError> {
    let mut app = App::new();
    app.refresh(client);
    let mut last_refresh = Instant::now();

    loop {
        terminal
            .draw(|frame| draw(frame, &mut app))
            .map_err(|err| CliError::internal(format!("draw: {err}")))?;

        let timeout = refresh
            .checked_sub(last_refresh.elapsed())
            .unwrap_or(Duration::from_millis(50));
        if event::poll(timeout).map_err(|err| CliError::internal(format!("event poll: {err}")))? {
            match event::read().map_err(|err| CliError::internal(format!("event read: {err}")))? {
                Event::Key(key) if key.kind == KeyEventKind::Press => match key.code {
                    KeyCode::Char('q') | KeyCode::Esc if app.detail.is_none() => return Ok(()),
                    KeyCode::Esc => {
                        app.detail = None;
                    }
                    KeyCode::Char('r') => {
                        app.refresh(client);
                        last_refresh = Instant::now();
                    }
                    KeyCode::Down | KeyCode::Char('j') if app.detail.is_none() => {
                        let len = app.agents().len();
                        if len > 0 {
                            app.selected = (app.selected + 1).min(len - 1);
                            app.table.select(Some(app.selected));
                        }
                    }
                    KeyCode::Up | KeyCode::Char('k') if app.detail.is_none() => {
                        app.selected = app.selected.saturating_sub(1);
                        app.table.select(Some(app.selected));
                    }
                    KeyCode::Enter if app.detail.is_none() => {
                        if let Some(agent_id) = app.selected_agent_id() {
                            match client.get(&format!("/v1/agents/{agent_id}"), &[]) {
                                Ok(detail) => app.detail = Some(detail),
                                Err(err) => app.error = Some(err.body.message),
                            }
                        }
                    }
                    KeyCode::Tab | KeyCode::Right if app.detail.is_some() => {
                        app.pane = next_pane(app.pane);
                    }
                    KeyCode::Left if app.detail.is_some() => {
                        app.pane = prev_pane(app.pane);
                    }
                    KeyCode::Char('1') if app.detail.is_some() => app.pane = Pane::Tasks,
                    KeyCode::Char('2') if app.detail.is_some() => app.pane = Pane::Posts,
                    KeyCode::Char('3') if app.detail.is_some() => app.pane = Pane::Subscriptions,
                    KeyCode::Char('4') if app.detail.is_some() => app.pane = Pane::Runs,
                    _ => {}
                },
                _ => {}
            }
        }

        if last_refresh.elapsed() >= refresh {
            app.refresh(client);
            last_refresh = Instant::now();
        }
    }
}

const PANES: [Pane; 4] = [Pane::Tasks, Pane::Posts, Pane::Subscriptions, Pane::Runs];

impl Pane {
    fn label(self) -> &'static str {
        match self {
            Pane::Tasks => "1 tasks",
            Pane::Posts => "2 posts",
            Pane::Subscriptions => "3 subscriptions",
            Pane::Runs => "4 runs",
        }
    }

    fn color(self) -> Color {
        match self {
            Pane::Tasks => Color::Yellow,
            Pane::Posts => Color::Magenta,
            Pane::Subscriptions => Color::Cyan,
            Pane::Runs => Color::Blue,
        }
    }
}

/// Pane tabs, with the active one filled in.
fn pane_tabs(active: Pane) -> Line<'static> {
    Line::from(
        PANES
            .into_iter()
            .map(|pane| {
                let label = format!(" {} ", pane.label());
                if pane == active {
                    Span::styled(
                        label,
                        Style::default()
                            .fg(Color::Black)
                            .bg(pane.color())
                            .add_modifier(Modifier::BOLD),
                    )
                } else {
                    colored(label, pane.color())
                }
            })
            .collect::<Vec<_>>(),
    )
}

fn next_pane(pane: Pane) -> Pane {
    match pane {
        Pane::Tasks => Pane::Posts,
        Pane::Posts => Pane::Subscriptions,
        Pane::Subscriptions => Pane::Runs,
        Pane::Runs => Pane::Tasks,
    }
}

fn prev_pane(pane: Pane) -> Pane {
    match pane {
        Pane::Tasks => Pane::Runs,
        Pane::Posts => Pane::Tasks,
        Pane::Subscriptions => Pane::Posts,
        Pane::Runs => Pane::Subscriptions,
    }
}

fn draw(frame: &mut ratatui::Frame<'_>, app: &mut App) {
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Min(8),
            Constraint::Length(3),
        ])
        .split(frame.area());

    frame.render_widget(header(app), chunks[0]);
    if app.detail.is_some() {
        draw_detail(frame, app, chunks[1]);
    } else {
        draw_swarm(frame, app, chunks[1]);
    }
    frame.render_widget(footer(app), chunks[2]);
}

fn header(app: &App) -> Paragraph<'static> {
    let tasks = app.snapshot.get("tasks").cloned().unwrap_or(Value::Null);
    let agents = app.agents();
    let waking = agents
        .iter()
        .filter(|agent| agent.get("status").and_then(Value::as_str) == Some("waking"))
        .count();
    let working = agents
        .iter()
        .filter(|agent| agent.get("status").and_then(Value::as_str) == Some("working"))
        .count();
    let mut spans = vec![
        bold("corkboard swarm", Color::Cyan),
        dim("   agents "),
        count(agents.len().to_string(), Color::Cyan),
        dim("   waking "),
        count(waking.to_string(), status_color("waking")),
        dim("   working "),
        count(working.to_string(), status_color("working")),
        dim("   tasks"),
    ];
    for status in ["open", "claimed", "done", "failed"] {
        spans.push(dim(format!(" {status} ")));
        spans.push(count(num(&tasks, status), task_color(status)));
    }
    Paragraph::new(Line::from(spans)).block(panel(bold("monitor", Color::Cyan), Color::Cyan))
}

fn footer(app: &App) -> Paragraph<'static> {
    let keys: &[(&str, &str)] = if app.detail.is_some() {
        &[
            ("esc", "back"),
            ("tab/1-4", "panes"),
            ("r", "refresh"),
            ("q", "quit from swarm"),
        ]
    } else {
        &[
            ("↑↓/jk", "select"),
            ("enter", "drill in"),
            ("r", "refresh"),
            ("q", "quit"),
        ]
    };
    let mut spans = Vec::new();
    for (key, action) in keys {
        spans.push(bold(*key, Color::Cyan));
        spans.push(Span::raw(format!(" {action}   ")));
    }
    let mut color = Color::Blue;
    if let Some(error) = &app.error {
        color = Color::Red;
        spans.push(bold(format!(" error: {error}"), color));
    }
    Paragraph::new(Line::from(spans)).block(panel(bold("keys", color), color))
}

fn draw_swarm(frame: &mut ratatui::Frame<'_>, app: &mut App, area: ratatui::layout::Rect) {
    let rows = app.agents().into_iter().map(|agent| {
        let id = agent
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("-")
            .to_owned();
        let status = agent
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("idle")
            .to_owned();
        let flash = app.flashing(&id);
        let mut style = Style::default().fg(status_color(&status));
        if flash {
            style = style
                .fg(Color::Black)
                .bg(status_color(&status))
                .add_modifier(Modifier::BOLD);
        } else if status == "waking" {
            style = style.add_modifier(Modifier::BOLD);
        }
        let last_run = str_field(&agent, "last_run_status");
        let name = str_field(&agent, "display_name");
        let id_color = id_color(&id);
        Row::new(vec![
            Cell::from(bold(id, id_color)),
            Cell::from(status).style(style),
            Cell::from(count(
                num(&agent, "claimed_task_count"),
                task_color("claimed"),
            )),
            Cell::from(count(num(&agent, "subscription_count"), Color::Cyan)),
            Cell::from(colored(last_run.clone(), run_color(&last_run))),
            Cell::from(colored(name, id_color)),
        ])
    });

    let mut legend = vec![bold("agents", Color::Blue)];
    for status in ["waking", "working", "failed", "idle"] {
        legend.push(colored(format!("  ● {status}"), status_color(status)));
    }

    let table = Table::new(
        rows,
        [
            Constraint::Percentage(24),
            Constraint::Length(10),
            Constraint::Length(7),
            Constraint::Length(6),
            Constraint::Length(12),
            Constraint::Percentage(24),
        ],
    )
    .header(
        Row::new(vec!["AGENT", "STATUS", "TASKS", "SUBS", "LAST RUN", "NAME"]).style(
            Style::default()
                .fg(Color::Blue)
                .add_modifier(Modifier::BOLD | Modifier::UNDERLINED),
        ),
    )
    .block(panel(legend, Color::Blue))
    .highlight_symbol(bold("▶ ", Color::Cyan))
    .row_highlight_style(Style::default().add_modifier(Modifier::REVERSED));

    frame.render_stateful_widget(table, area, &mut app.table);
}

fn draw_detail(frame: &mut ratatui::Frame<'_>, app: &App, area: ratatui::layout::Rect) {
    let Some(detail) = &app.detail else {
        return;
    };
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Length(5), Constraint::Min(6)])
        .split(area);

    let agent = detail.get("agent").cloned().unwrap_or(Value::Null);
    let status = detail
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("idle");
    let id = str_field(&agent, "id");
    let last_run = opt_field(detail, "last_run_status");
    let id_color = id_color(&id);
    let summary = Paragraph::new(vec![
        Line::from(vec![
            bold(id, id_color),
            Span::raw("  "),
            bold(status, status_color(status)),
        ]),
        Line::from(vec![
            dim("claimed "),
            count(num(detail, "claimed_task_count"), task_color("claimed")),
            dim("   subscriptions "),
            count(num(detail, "subscription_count"), Color::Cyan),
            dim(format!(
                "   last run {} (",
                opt_field(detail, "last_run_at")
            )),
            colored(last_run.clone(), run_color(&last_run)),
            dim(")"),
        ]),
    ])
    .block(panel(
        bold("agent", status_color(status)),
        status_color(status),
    ));
    frame.render_widget(summary, chunks[0]);

    let body = match app.pane {
        Pane::Tasks => render_tasks(detail.get("tasks")),
        Pane::Posts => render_posts(detail.get("posts")),
        Pane::Subscriptions => render_subscriptions(detail.get("subscriptions")),
        Pane::Runs => render_runs(detail.get("runs")),
    };
    frame.render_widget(
        Paragraph::new(body)
            .wrap(Wrap { trim: false })
            .block(panel(pane_tabs(app.pane), app.pane.color())),
        chunks[1],
    );
}

fn items(value: Option<&Value>) -> &[Value] {
    value.and_then(Value::as_array).map_or(&[], Vec::as_slice)
}

fn render_tasks(value: Option<&Value>) -> Vec<Line<'static>> {
    let items = items(value);
    if items.is_empty() {
        return vec![dim("no tasks claimed by this agent").into()];
    }
    items
        .iter()
        .map(|task| {
            let status = str_field(task, "status");
            let thread = str_field(task, "thread_id");
            let status_color = task_color(&status);
            let thread_color = id_color(&thread);
            Line::from(vec![
                Span::raw(str_field(task, "id")),
                Span::raw("  "),
                bold(status, status_color),
                dim("  thread "),
                colored(thread, thread_color),
                dim(format!("  lease {}", opt_field(task, "lease_until"))),
            ])
        })
        .collect()
}

fn render_posts(value: Option<&Value>) -> Vec<Line<'static>> {
    let items = items(value);
    if items.is_empty() {
        return vec![dim("no posts by this agent").into()];
    }
    let mut lines = Vec::new();
    for post in items {
        if !lines.is_empty() {
            lines.push(Line::default());
        }
        let kind = str_field(post, "kind");
        let color = kind_color(&kind);
        lines.push(Line::from(vec![
            bold(format!("#{} ", num(post, "id")), Color::Cyan),
            bold(kind, color),
            dim(format!("  {}", str_field(post, "created_at"))),
        ]));
        // A Line holds one row, so keep multi-line summaries split.
        lines.extend(
            str_field(post, "summary")
                .lines()
                .map(|line| Line::from(line.to_owned())),
        );
    }
    lines
}

fn render_subscriptions(value: Option<&Value>) -> Vec<Line<'static>> {
    let items = items(value);
    if items.is_empty() {
        return vec![dim("no subscriptions").into()];
    }
    items
        .iter()
        .map(|item| {
            let thread = str_field(item, "thread_id");
            let color = id_color(&thread);
            Line::from(vec![
                dim("thread "),
                colored(thread, color),
                dim("  last_read "),
                count(num(item, "last_read"), Color::Cyan),
            ])
        })
        .collect()
}

fn render_runs(value: Option<&Value>) -> Vec<Line<'static>> {
    let items = items(value);
    if items.is_empty() {
        return vec![dim("no runs").into()];
    }
    items
        .iter()
        .map(|run| {
            let status = str_field(run, "status");
            let color = run_color(&status);
            Line::from(vec![
                dim(str_field(run, "created_at")),
                Span::raw("  "),
                bold(status, color),
                Span::raw(format!("  {}", str_field(run, "event_id"))),
            ])
        })
        .collect()
}

fn str_field(value: &Value, key: &str) -> String {
    value
        .get(key)
        .and_then(Value::as_str)
        .unwrap_or("-")
        .to_owned()
}

fn opt_field(value: &Value, key: &str) -> String {
    match value.get(key) {
        Some(Value::String(text)) => text.clone(),
        Some(Value::Null) | None => "-".to_owned(),
        Some(other) => other.to_string(),
    }
}

fn num(value: &Value, key: &str) -> String {
    value
        .get(key)
        .map(|item| match item {
            Value::Number(number) => number.to_string(),
            Value::String(text) => text.clone(),
            _ => "-".to_owned(),
        })
        .unwrap_or_else(|| "-".to_owned())
}

/// Render the swarm table into a ratatui buffer for tests.
#[cfg(test)]
pub fn render_swarm_for_test(snapshot: Value, width: u16, height: u16) -> String {
    use ratatui::backend::TestBackend;

    let backend = TestBackend::new(width, height);
    let mut terminal = Terminal::new(backend).expect("test terminal");
    let mut app = App::new();
    app.snapshot = snapshot;
    terminal
        .draw(|frame| draw(frame, &mut app))
        .expect("draw swarm");
    buffer_text(terminal.backend().buffer())
}

#[cfg(test)]
fn buffer_text(buffer: &ratatui::buffer::Buffer) -> String {
    let area = buffer.area;
    let mut out = String::new();
    for y in 0..area.height {
        for x in 0..area.width {
            out.push_str(buffer[(x, y)].symbol());
        }
        out.push('\n');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn waking_status_is_yellow() {
        assert_eq!(status_color("waking"), Color::Yellow);
        assert_eq!(status_color("working"), Color::Green);
        assert_eq!(status_color("failed"), Color::Red);
    }

    #[test]
    fn swarm_view_shows_agent_status() {
        let rendered = render_swarm_for_test(
            json!({
                "agents": [{
                    "id": "architecture",
                    "display_name": "Architecture",
                    "status": "waking",
                    "claimed_task_count": 1,
                    "subscription_count": 2,
                    "last_run_status": "started"
                }],
                "tasks": {"open": 1, "claimed": 1, "done": 0, "failed": 0}
            }),
            100,
            20,
        );
        assert!(rendered.contains("architecture"), "{rendered}");
        assert!(rendered.contains("waking"), "{rendered}");
        assert!(rendered.contains("corkboard swarm"), "{rendered}");
    }

    /// Foreground of the first cell where `needle` is drawn.
    fn color_of(app: &mut App, needle: &str) -> Color {
        let backend = ratatui::backend::TestBackend::new(120, 20);
        let mut terminal = Terminal::new(backend).expect("test terminal");
        terminal.draw(|frame| draw(frame, app)).expect("draw");
        let buffer = terminal.backend().buffer();
        let width = needle.chars().count() as u16;
        for y in 0..buffer.area.height {
            for x in 0..=buffer.area.width - width {
                let text: String = (x..x + width).map(|x| buffer[(x, y)].symbol()).collect();
                if text == needle {
                    return buffer[(x, y)].fg;
                }
            }
        }
        panic!("{needle:?} not drawn:\n{}", buffer_text(buffer));
    }

    #[test]
    fn id_colors_are_stable_and_avoid_status_colors() {
        for n in 0..100 {
            let id = format!("agent-{n}");
            assert_eq!(id_color(&id), id_color(&id));
            assert!(![Color::Red, Color::Yellow, Color::Green].contains(&id_color(&id)));
        }
    }

    #[test]
    fn swarm_view_colors_ids_runs_and_errors() {
        let mut app = App::new();
        app.snapshot = json!({"agents": [{
            "id": "architecture", "status": "idle", "last_run_status": "succeeded"
        }]});
        app.error = Some("boom".to_owned());
        assert_eq!(color_of(&mut app, "architecture"), id_color("architecture"));
        assert_eq!(color_of(&mut app, "succeeded"), Color::Green);
        assert_eq!(color_of(&mut app, "error: boom"), Color::Red);
    }

    #[test]
    fn detail_panes_color_status_and_keep_multiline_summaries() {
        let mut app = App::new();
        app.detail = Some(json!({
            "agent": {"id": "architecture"},
            "status": "working",
            "tasks": [{"id": "t1", "status": "claimed", "thread_id": "th1"}],
            "posts": [{"id": 7, "kind": "question", "summary": "first\nsecond"}],
            "runs": [{"event_id": "e1", "status": "failed"}]
        }));
        assert_eq!(color_of(&mut app, "working  "), Color::Green);
        assert_eq!(color_of(&mut app, "t1  claimed"), Color::Reset);
        assert_eq!(color_of(&mut app, "claimed  thread"), Color::Yellow);
        assert_eq!(color_of(&mut app, "th1"), id_color("th1"));
        app.pane = Pane::Posts;
        assert_eq!(color_of(&mut app, "question"), Color::Magenta);
        color_of(&mut app, "│first ");
        color_of(&mut app, "│second ");
        app.pane = Pane::Runs;
        assert_eq!(color_of(&mut app, "failed  e1"), Color::Red);
    }
}
