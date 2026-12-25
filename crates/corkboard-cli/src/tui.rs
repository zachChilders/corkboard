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
    ops: Option<Value>,
    ops_forbidden: bool,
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
            ops: None,
            ops_forbidden: false,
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

        match client.get("/v1/ops", &[]) {
            Ok(ops) => {
                self.ops = Some(ops);
                self.ops_forbidden = false;
            }
            Err(err) => {
                self.ops = None;
                // An agent credential may use the monitor but not the
                // operator signals; the header says so instead of an error.
                self.ops_forbidden = err.body.http_status == Some(403);
                if !self.ops_forbidden && self.error.is_none() {
                    self.error = Some(err.body.message);
                }
            }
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
            Constraint::Length(5),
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

fn header(app: &App) -> Paragraph<'_> {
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
    let swarm = format!(
        "corkboard swarm   agents {}   waking {}   working {}   tasks open {} claimed {} done {} failed {}",
        agents.len(),
        waking,
        working,
        num(&tasks, "open"),
        num(&tasks, "claimed"),
        num(&tasks, "done"),
        num(&tasks, "failed")
    );
    let ops_line = if app.ops_forbidden {
        "ops unavailable: operator credential required".to_owned()
    } else {
        ops_header(app.ops.as_ref())
    };
    Paragraph::new(format!("{swarm}\n{ops_line}"))
        .block(Block::default().borders(Borders::ALL).title("monitor"))
}

fn ops_header(ops: Option<&Value>) -> String {
    let Some(ops) = ops else {
        return "ops unavailable".to_owned();
    };
    let healthy = ops.get("healthy").and_then(Value::as_bool) == Some(true);
    let signals = ops.get("signals").cloned().unwrap_or(Value::Null);
    let outbox = signals.get("outbox_age").cloned().unwrap_or(Value::Null);
    let dispatcher = signals
        .get("dispatcher_lag")
        .cloned()
        .unwrap_or(Value::Null);
    let leases = signals
        .get("expired_leases")
        .cloned()
        .unwrap_or(Value::Null);
    let tokens = signals
        .get("tokens_per_task")
        .cloned()
        .unwrap_or(Value::Null);
    format!(
        "ops {}   outbox {}s   dispatcher lag {}s   expired leases {}   max tokens {}",
        if healthy { "healthy" } else { "ALERT" },
        num(&outbox, "age_secs"),
        dispatcher
            .get("lag_secs")
            .and_then(Value::as_i64)
            .map(|value| value.to_string())
            .unwrap_or_else(|| "-".to_owned()),
        num(&leases, "count"),
        num(&tokens, "max_tokens_spent")
    )
}

fn footer(app: &App) -> Paragraph<'_> {
    let help = if app.detail.is_some() {
        "esc back   tab/1-4 panes   r refresh   q quit from swarm"
    } else {
        "↑↓/jk select   enter drill in   r refresh   q quit"
    };
    let text = match &app.error {
        Some(error) => format!("{help}    error: {error}"),
        None => help.to_owned(),
    };
    Paragraph::new(text).block(Block::default().borders(Borders::ALL).title("keys"))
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
        Row::new(vec![
            Cell::from(id),
            Cell::from(status).style(style),
            Cell::from(num(&agent, "claimed_task_count")),
            Cell::from(num(&agent, "subscription_count")),
            Cell::from(
                agent
                    .get("last_run_status")
                    .and_then(Value::as_str)
                    .unwrap_or("-")
                    .to_owned(),
            ),
            Cell::from(
                agent
                    .get("display_name")
                    .and_then(Value::as_str)
                    .unwrap_or("-")
                    .to_owned(),
            ),
        ])
    });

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
        Row::new(vec!["AGENT", "STATUS", "TASKS", "SUBS", "LAST RUN", "NAME"])
            .style(Style::default().add_modifier(Modifier::BOLD)),
    )
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title("agents  yellow=waking  green=working  red=failed"),
    )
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
    let summary = Paragraph::new(vec![
        Line::from(vec![
            Span::raw(format!("{}  ", str_field(&agent, "id"))),
            Span::styled(
                status.to_owned(),
                Style::default()
                    .fg(status_color(status))
                    .add_modifier(Modifier::BOLD),
            ),
        ]),
        Line::from(format!(
            "claimed {}   subscriptions {}   last run {} ({})",
            num(detail, "claimed_task_count"),
            num(detail, "subscription_count"),
            opt_field(detail, "last_run_at"),
            opt_field(detail, "last_run_status")
        )),
    ])
    .block(Block::default().borders(Borders::ALL).title("agent"));
    frame.render_widget(summary, chunks[0]);

    let (title, body) = match app.pane {
        Pane::Tasks => ("tasks  [1]", render_tasks(detail.get("tasks"))),
        Pane::Posts => ("posts  [2]", render_posts(detail.get("posts"))),
        Pane::Subscriptions => (
            "subscriptions  [3]",
            render_subscriptions(detail.get("subscriptions")),
        ),
        Pane::Runs => ("runs  [4]", render_runs(detail.get("runs"))),
    };
    frame.render_widget(
        Paragraph::new(body)
            .wrap(Wrap { trim: false })
            .block(Block::default().borders(Borders::ALL).title(title)),
        chunks[1],
    );
}

fn render_tasks(value: Option<&Value>) -> String {
    let items = value.and_then(Value::as_array).cloned().unwrap_or_default();
    if items.is_empty() {
        return "no tasks claimed by this agent".to_owned();
    }
    items
        .iter()
        .map(|task| {
            format!(
                "{}  {}  thread {}  lease {}",
                str_field(task, "id"),
                str_field(task, "status"),
                str_field(task, "thread_id"),
                opt_field(task, "lease_until")
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn render_posts(value: Option<&Value>) -> String {
    let items = value.and_then(Value::as_array).cloned().unwrap_or_default();
    if items.is_empty() {
        return "no posts by this agent".to_owned();
    }
    items
        .iter()
        .map(|post| {
            format!(
                "#{} {}  {}\n{}",
                num(post, "id"),
                str_field(post, "kind"),
                str_field(post, "created_at"),
                str_field(post, "summary")
            )
        })
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn render_subscriptions(value: Option<&Value>) -> String {
    let items = value.and_then(Value::as_array).cloned().unwrap_or_default();
    if items.is_empty() {
        return "no subscriptions".to_owned();
    }
    items
        .iter()
        .map(|item| {
            format!(
                "thread {}  last_read {}",
                str_field(item, "thread_id"),
                num(item, "last_read")
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn render_runs(value: Option<&Value>) -> String {
    let items = value.and_then(Value::as_array).cloned().unwrap_or_default();
    if items.is_empty() {
        return "no runs".to_owned();
    }
    items
        .iter()
        .map(|run| {
            format!(
                "{}  {}  {}",
                str_field(run, "created_at"),
                str_field(run, "status"),
                str_field(run, "event_id")
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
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
}
