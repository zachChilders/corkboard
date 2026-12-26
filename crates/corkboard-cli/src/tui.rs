//! k9s-style swarm monitor.
//!
//! Three views: a list of every agent with a derived status, a grid of live
//! panes with every agent's output, and a detail view of one agent that can
//! also send it a prompt. Status colors change when an agent starts waking or
//! working. `m` opens the message feed over any of them.
//!
//! Wake display uses the API `waking` status: a `started` `agent_runs` row
//! newer than the wake window. The dispatcher does not store a distinct wake
//! confirmation, so this is a recent-start heuristic.

mod messages;
mod theme;
mod transcript;

use std::collections::HashMap;
use std::io::{self, IsTerminal, stdout};
use std::time::{Duration, Instant};

use crossterm::event::{
    self, DisableBracketedPaste, EnableBracketedPaste, Event, KeyCode, KeyEvent, KeyEventKind,
    KeyModifiers,
};
use crossterm::execute;
use crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Direction, Layout, Position, Rect};
use ratatui::style::{Modifier, Style, Stylize};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Borders, Cell, Paragraph, Row, Table, TableState, Wrap};
use serde_json::{Value, json};
use unicode_width::UnicodeWidthChar;

use self::messages::Messages;
use self::theme::{Role, Theme};
use self::transcript::Transcripts;
use crate::client::BoardClient;
use crate::error::CliError;
use crate::update::RunningExe;

const FLASH_FOR: Duration = Duration::from_secs(4);
/// Smallest useful pane. The grid scrolls rather than shrink below this.
const MIN_PANE_WIDTH: u16 = 40;
const MIN_PANE_HEIGHT: u16 = 8;
/// Tool result lines shown in a grid pane.
const PANE_RESULT_LINES: usize = 3;

/// Role of a derived agent status.
fn status_role(status: &str) -> Role {
    match status {
        "waking" => Role::Waking,
        "working" => Role::Working,
        "failed" => Role::Failed,
        _ => Role::Idle,
    }
}

/// Role of a task or run status.
fn outcome_role(status: &str) -> Role {
    match status {
        "failed" => Role::Failed,
        "done" | "succeeded" | "-" => Role::Done,
        _ => Role::Active,
    }
}

/// Role of a post kind.
fn kind_role(kind: &str) -> Role {
    match kind {
        "finding" => Role::Finding,
        "question" => Role::Question,
        _ => Role::Update,
    }
}

fn tagged(text: impl Into<String>, role: Role) -> Span<'static> {
    Span::styled(text.into(), Style::default().fg(role.into()))
}

fn strong(text: impl Into<String>) -> Span<'static> {
    Span::styled(text.into(), Style::default().add_modifier(Modifier::BOLD))
}

fn bold(text: impl Into<String>, role: Role) -> Span<'static> {
    strong(text).fg(role)
}

/// Secondary text: labels, timestamps, and placeholders.
fn dim(text: impl Into<String>) -> Span<'static> {
    tagged(text, Role::Muted)
}

/// A count, dimmed when there is nothing to see.
fn count(text: String) -> Span<'static> {
    if text == "0" || text == "-" {
        dim(text)
    } else {
        strong(text)
    }
}

/// Bordered block. Borders stay gray unless they mark focus or a problem.
fn panel(title: impl Into<Line<'static>>) -> Block<'static> {
    Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Role::Border.into()))
        .title_style(Style::default().fg(Role::Title.into()))
        .title(title)
}

/// Launch the interactive monitor. Requires a terminal.
pub fn run(client: &BoardClient, refresh_ms: u64, theme: &str) -> Result<(), CliError> {
    let (themes, theme) = theme::load(theme).map_err(CliError::usage)?;
    if !io::stdout().is_terminal() || !io::stdin().is_terminal() {
        return Err(CliError::usage(
            "monitor requires a terminal; run it from an interactive shell",
        ));
    }
    if refresh_ms < 200 {
        return Err(CliError::usage("refresh_ms must be at least 200"));
    }

    let exe = RunningExe::capture();
    enable_raw_mode().map_err(|err| CliError::internal(format!("raw mode: {err}")))?;
    let mut stdout = stdout();
    execute!(stdout, EnterAlternateScreen, EnableBracketedPaste)
        .map_err(|err| CliError::internal(format!("alternate screen: {err}")))?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal =
        Terminal::new(backend).map_err(|err| CliError::internal(format!("terminal: {err}")))?;

    let result = run_loop(
        &mut terminal,
        client,
        Duration::from_millis(refresh_ms),
        App::new(themes, theme),
        exe.as_ref(),
    );

    disable_raw_mode().ok();
    execute!(
        terminal.backend_mut(),
        DisableBracketedPaste,
        LeaveAlternateScreen
    )
    .ok();
    terminal.show_cursor().ok();
    match (result?, exe) {
        (Exit::Reload, Some(exe)) => Err(exe.restart()),
        _ => Ok(()),
    }
}

/// Why the event loop ended.
enum Exit {
    Quit,
    /// Continue in the CLI build that replaced this one.
    Reload,
}

/// Tab of the detail view.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Pane {
    Live,
    Tasks,
    Posts,
    Subscriptions,
    Runs,
}

const PANES: [Pane; 5] = [
    Pane::Live,
    Pane::Tasks,
    Pane::Posts,
    Pane::Subscriptions,
    Pane::Runs,
];

impl Pane {
    fn label(self) -> &'static str {
        match self {
            Pane::Live => "1 live",
            Pane::Tasks => "2 tasks",
            Pane::Posts => "3 posts",
            Pane::Subscriptions => "4 subscriptions",
            Pane::Runs => "5 runs",
        }
    }
}

/// Pane tabs, with the active one accented.
fn pane_tabs(active: Pane) -> Line<'static> {
    Line::from(
        PANES
            .into_iter()
            .map(|pane| {
                let label = format!(" {} ", pane.label());
                if pane == active {
                    bold(label, Role::Accent)
                } else {
                    dim(label)
                }
            })
            .collect::<Vec<_>>(),
    )
}

/// Swarm-wide view, and where Esc returns to from a detail view.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Overview {
    List,
    Panes,
}

/// One agent, pinned by id so a changing agent list cannot redirect a prompt.
struct Detail {
    agent_id: String,
    data: Value,
    pane: Pane,
    /// Lines scrolled up from the newest output. Zero follows the output.
    scroll: usize,
    /// Entries received when the pane was last drawn.
    seen: usize,
    /// Size of the live pane when it was last drawn.
    page: usize,
    draft: String,
    editing: bool,
    /// Outcome of the last prompt: whether it was sent, and what to say.
    notice: Option<(bool, String)>,
}

impl Detail {
    fn new(agent_id: String) -> Self {
        Self {
            agent_id,
            data: Value::Null,
            pane: Pane::Live,
            scroll: 0,
            seen: 0,
            page: 1,
            draft: String::new(),
            editing: false,
            notice: None,
        }
    }

    fn switch_pane(&mut self, step: usize) {
        let index = PANES.iter().position(|pane| *pane == self.pane);
        self.pane = PANES[(index.unwrap_or(0) + step) % PANES.len()];
    }
}

/// Work a key press asks the event loop to do.
#[derive(Debug, PartialEq, Eq)]
enum Action {
    None,
    Quit,
    Reload,
    Refresh,
    Prompt,
    /// Load older messages if the feed selection needs them.
    LoadOlder,
}

struct App {
    themes: Vec<Theme>,
    /// Index of the theme in use.
    theme: usize,
    snapshot: Value,
    transcripts: Transcripts,
    overview: Overview,
    detail: Option<Detail>,
    /// Message feed, drawn over the current view while open.
    messages: Option<Messages>,
    ops: Option<Value>,
    ops_forbidden: bool,
    selected: usize,
    table: TableState,
    /// Columns in the pane grid when it was last drawn.
    grid_columns: usize,
    error: Option<String>,
    /// A newer CLI build has been installed since this monitor started.
    update_ready: bool,
    previous_status: HashMap<String, String>,
    flash_until: HashMap<String, Instant>,
}

impl App {
    fn new(themes: Vec<Theme>, theme: usize) -> Self {
        let mut table = TableState::default();
        table.select(Some(0));
        Self {
            themes,
            theme,
            snapshot: Value::Null,
            transcripts: Transcripts::default(),
            overview: Overview::List,
            ops: None,
            ops_forbidden: false,
            detail: None,
            messages: None,
            selected: 0,
            table,
            grid_columns: 1,
            error: None,
            update_ready: false,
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

    fn select(&mut self, index: usize) {
        let len = self.agents().len();
        self.selected = index.min(len.saturating_sub(1));
        self.table.select((len > 0).then_some(self.selected));
    }

    /// Replace the snapshot, keeping the same agent selected if it still exists.
    fn set_snapshot(&mut self, snapshot: Value) {
        let selected = self.selected_agent_id();
        self.note_status_changes(&snapshot);
        self.snapshot = snapshot;
        let index = self
            .agents()
            .iter()
            .position(|agent| agent["id"].as_str() == selected.as_deref())
            .unwrap_or(self.selected);
        self.select(index);
    }

    fn refresh(&mut self, client: &BoardClient) {
        self.error = None;
        match client.get("/v1/monitor", &[]) {
            Ok(snapshot) => self.set_snapshot(snapshot),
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
        if let Err(err) = self.transcripts.poll(client) {
            self.error.get_or_insert(err.body.message);
        }
        if let Some(detail) = &mut self.detail {
            match client.get(&agent_path(&detail.agent_id, ""), &[]) {
                Ok(data) => detail.data = data,
                Err(err) => {
                    self.error.get_or_insert(err.body.message);
                }
            }
        }
        if let Some(messages) = &mut self.messages
            && let Err(err) = messages.refresh(|before| messages::fetch_page(client, before))
        {
            self.error.get_or_insert(err.body.message);
        }
    }

    fn load_older_messages(&mut self, client: &BoardClient) {
        if let Some(messages) = &mut self.messages
            && let Err(err) =
                messages.load_older_if_needed(|before| messages::fetch_page(client, before))
        {
            self.error = Some(err.body.message);
        }
    }

    fn open_messages(&mut self) -> Action {
        self.messages = Some(Messages::default());
        Action::Refresh
    }

    /// Send the draft to the agent on screen. A failed draft is kept.
    fn send_prompt(&mut self, client: &BoardClient) {
        let Some(detail) = &mut self.detail else {
            return;
        };
        let body = json!({ "prompt": detail.draft });
        detail.notice = Some(
            match client.post(&agent_path(&detail.agent_id, "/prompt"), &body) {
                Ok(_) => {
                    detail.draft.clear();
                    detail.editing = false;
                    detail.pane = Pane::Live;
                    detail.scroll = 0;
                    (true, "sent; the agent answers in the live pane".to_owned())
                }
                Err(err) => (false, format!("not sent: {}", err.body.message)),
            },
        );
    }

    fn on_paste(&mut self, text: &str) {
        if let Some(detail) = &mut self.detail
            && detail.editing
        {
            detail
                .draft
                .push_str(&text.replace("\r\n", "\n").replace('\r', "\n"));
        }
    }

    fn on_key(&mut self, key: KeyEvent) -> Action {
        let control = key.modifiers.contains(KeyModifiers::CONTROL);
        if control && key.code == KeyCode::Char('c') {
            return Action::Quit;
        }
        let editing = self.messages.is_none() && self.detail.as_ref().is_some_and(|d| d.editing);
        if self.update_ready && !editing && key.code == KeyCode::Char('u') {
            return Action::Reload;
        }
        if !editing && key.code == KeyCode::Char('t') {
            self.theme = (self.theme + 1) % self.themes.len();
            return Action::None;
        }
        if let Some(messages) = &mut self.messages {
            if key.code == KeyCode::Char('r') {
                return Action::Refresh;
            }
            if messages.handle_key(key.code) == messages::Action::Close {
                self.messages = None;
                return Action::None;
            }
            return Action::LoadOlder;
        }
        match &mut self.detail {
            Some(detail) if detail.editing => match key.code {
                KeyCode::Esc => detail.editing = false,
                KeyCode::Enter if !detail.draft.trim().is_empty() => return Action::Prompt,
                KeyCode::Backspace => {
                    detail.draft.pop();
                }
                KeyCode::Char('u') if control => detail.draft.clear(),
                KeyCode::Char(ch) if !control => detail.draft.push(ch),
                _ => {}
            },
            Some(detail) => match key.code {
                KeyCode::Esc => self.detail = None,
                KeyCode::Char('r') => return Action::Refresh,
                KeyCode::Char('m') => return self.open_messages(),
                KeyCode::Char('i') => {
                    detail.editing = true;
                    detail.notice = None;
                }
                KeyCode::Tab | KeyCode::Right => detail.switch_pane(1),
                KeyCode::BackTab | KeyCode::Left => detail.switch_pane(PANES.len() - 1),
                KeyCode::Char(ch @ '1'..='5') => detail.pane = PANES[ch as usize - '1' as usize],
                KeyCode::Up | KeyCode::Char('k') => detail.scroll += 1,
                KeyCode::Down | KeyCode::Char('j') => {
                    detail.scroll = detail.scroll.saturating_sub(1);
                }
                KeyCode::PageUp => detail.scroll += detail.page,
                KeyCode::PageDown => detail.scroll = detail.scroll.saturating_sub(detail.page),
                KeyCode::End | KeyCode::Char('G') => detail.scroll = 0,
                _ => {}
            },
            None => return self.on_overview_key(key.code),
        }
        Action::None
    }

    fn on_overview_key(&mut self, code: KeyCode) -> Action {
        let panes = self.overview == Overview::Panes;
        let row = if panes { self.grid_columns } else { 1 };
        match code {
            KeyCode::Char('q') => return Action::Quit,
            KeyCode::Esc if !panes => return Action::Quit,
            KeyCode::Esc => self.overview = Overview::List,
            KeyCode::Char('v') => {
                self.overview = if panes {
                    Overview::List
                } else {
                    Overview::Panes
                };
            }
            KeyCode::Char('r') => return Action::Refresh,
            KeyCode::Char('m') => return self.open_messages(),
            KeyCode::Down | KeyCode::Char('j') => {
                if self.selected + row < self.agents().len() {
                    self.select(self.selected + row);
                }
            }
            KeyCode::Up | KeyCode::Char('k') => {
                if self.selected >= row {
                    self.select(self.selected - row);
                }
            }
            KeyCode::Right | KeyCode::Char('l') if panes => self.select(self.selected + 1),
            KeyCode::Left | KeyCode::Char('h') if panes => {
                self.select(self.selected.saturating_sub(1));
            }
            KeyCode::Enter => {
                if let Some(agent_id) = self.selected_agent_id() {
                    self.detail = Some(Detail::new(agent_id));
                    return Action::Refresh;
                }
            }
            _ => {}
        }
        Action::None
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

/// Agent route with the id percent-encoded as one path segment.
fn agent_path(agent_id: &str, suffix: &str) -> String {
    let mut path = "/v1/agents/".to_owned();
    for byte in agent_id.bytes() {
        if byte.is_ascii_alphanumeric() || b"-_.~".contains(&byte) {
            path.push(char::from(byte));
        } else {
            path.push_str(&format!("%{byte:02X}"));
        }
    }
    path + suffix
}

fn run_loop(
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
    client: &BoardClient,
    refresh: Duration,
    mut app: App,
    exe: Option<&RunningExe>,
) -> Result<Exit, CliError> {
    app.refresh(client);
    let mut last_refresh = Instant::now();

    loop {
        app.update_ready = exe.is_some_and(RunningExe::replaced);
        terminal
            .draw(|frame| draw(frame, &mut app))
            .map_err(|err| CliError::internal(format!("draw: {err}")))?;

        let timeout = refresh.saturating_sub(last_refresh.elapsed());
        let mut action = Action::None;
        if event::poll(timeout).map_err(|err| CliError::internal(format!("event poll: {err}")))? {
            match event::read().map_err(|err| CliError::internal(format!("event read: {err}")))? {
                Event::Key(key) if key.kind != KeyEventKind::Release => action = app.on_key(key),
                Event::Paste(text) => app.on_paste(&text),
                _ => {}
            }
        }
        match action {
            Action::Quit => return Ok(Exit::Quit),
            Action::Reload => return Ok(Exit::Reload),
            Action::Prompt => app.send_prompt(client),
            Action::LoadOlder => app.load_older_messages(client),
            Action::Refresh | Action::None => {}
        }

        if matches!(action, Action::Refresh | Action::Prompt) || last_refresh.elapsed() >= refresh {
            app.refresh(client);
            last_refresh = Instant::now();
        }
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
    if let Some(messages) = &mut app.messages {
        messages.draw(frame, chunks[1]);
    } else if app.detail.is_some() {
        draw_detail(frame, app, chunks[1]);
    } else if app.overview == Overview::Panes {
        draw_panes(frame, app, chunks[1]);
    } else {
        draw_swarm(frame, app, chunks[1]);
    }
    frame.render_widget(footer(app), chunks[2]);
    app.themes[app.theme].apply(frame.buffer_mut());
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
        bold("corkboard swarm", Role::Title),
        dim("   agents "),
        count(agents.len().to_string()),
        dim("   waking "),
        count(waking.to_string()),
        dim("   working "),
        count(working.to_string()),
        dim("   tasks"),
    ];
    for status in ["open", "claimed", "done", "failed"] {
        spans.push(dim(format!(" {status} ")));
        let mut span = count(num(&tasks, status));
        if status == "failed" && num(&tasks, status) != "0" {
            span = span.fg(outcome_role(status));
        }
        spans.push(span);
    }
    let ops = if app.ops_forbidden {
        dim("ops unavailable: operator credential required").into()
    } else {
        ops_header(app.ops.as_ref())
    };
    let mut title = vec![
        Span::raw("monitor"),
        dim(format!("  theme {}", app.themes[app.theme].name)),
    ];
    if app.update_ready {
        title.push(bold("  CLI updated, press u to reload", Role::Title));
    }
    Paragraph::new(vec![Line::from(spans), ops]).block(panel(Line::from(title)))
}

/// Operator signals, red when the API reports it unhealthy.
fn ops_header(ops: Option<&Value>) -> Line<'static> {
    let Some(ops) = ops else {
        return dim("ops unavailable").into();
    };
    let mut spans = vec![dim("ops ")];
    spans.push(if ops["healthy"].as_bool() == Some(true) {
        Span::raw("healthy")
    } else {
        Span::styled(
            " ALERT ",
            Style::default()
                .fg(Role::Error.into())
                .add_modifier(Modifier::BOLD | Modifier::REVERSED),
        )
    });
    for (label, signal, key, unit) in [
        ("outbox", "outbox_age", "age_secs", "s"),
        ("dispatcher lag", "dispatcher_lag", "lag_secs", "s"),
        ("expired leases", "expired_leases", "count", ""),
        ("max tokens", "tokens_per_task", "max_tokens_spent", ""),
    ] {
        let signal = &ops["signals"][signal];
        spans.push(dim(format!("   {label} ")));
        let value = format!("{}{unit}", num(signal, key));
        spans.push(if signal["healthy"].as_bool() == Some(false) {
            bold(value, Role::Failed)
        } else {
            Span::raw(value)
        });
    }
    Line::from(spans)
}

/// Key and what it does, for the footer.
type KeyHelp = (&'static str, &'static str);

fn footer(app: &App) -> Paragraph<'static> {
    let help: &[KeyHelp] = match (&app.messages, &app.detail, app.overview) {
        (Some(messages), _, _) => messages.help(),
        (None, Some(detail), _) if detail.editing => {
            &[("enter", "send"), ("esc", "stop editing"), ("^u", "clear")]
        }
        (None, Some(_), _) => &[
            ("i", "prompt"),
            ("↑↓/pgup/pgdn", "scroll"),
            ("end", "follow"),
            ("tab/1-5", "panes"),
            ("m", "messages"),
            ("esc", "back"),
        ],
        (None, None, Overview::List) => &[
            ("↑↓/jk", "select"),
            ("enter", "detail"),
            ("v", "live panes"),
            ("m", "messages"),
            ("t", "theme"),
            ("r", "refresh"),
            ("q", "quit"),
        ],
        (None, None, Overview::Panes) => &[
            ("arrows/hjkl", "select"),
            ("enter", "detail"),
            ("v", "list"),
            ("m", "messages"),
            ("t", "theme"),
            ("r", "refresh"),
            ("q", "quit"),
        ],
    };
    let mut spans = Vec::new();
    // The error goes first so a narrow terminal cuts the help, not the error.
    if let Some(error) = &app.error {
        spans.push(bold(format!("error: {error}   "), Role::Error));
    }
    for (key, action) in help {
        spans.push(bold(*key, Role::Key));
        spans.push(dim(format!(" {action}   ")));
    }
    Paragraph::new(Line::from(spans)).block(panel("keys"))
}

/// Live output of every agent, tiled. Scrolls by row to keep the selection visible.
fn draw_panes(frame: &mut ratatui::Frame<'_>, app: &mut App, area: Rect) {
    let agents = app.agents();
    if agents.is_empty() {
        frame.render_widget(Paragraph::new(dim("no agents")).block(panel("")), area);
        return;
    }
    let max_columns = usize::from(area.width / MIN_PANE_WIDTH).max(1);
    let columns = (1..=max_columns)
        .find(|columns| columns * columns >= agents.len())
        .unwrap_or(max_columns);
    app.grid_columns = columns;
    let rows = agents.len().div_ceil(columns);
    let visible = usize::from(area.height / MIN_PANE_HEIGHT).clamp(1, rows);
    let first = (app.selected / columns)
        .saturating_sub(visible - 1)
        .min(rows - visible);

    let row_areas = Layout::vertical(vec![Constraint::Fill(1); visible]).split(area);
    for (offset, row_area) in row_areas.iter().enumerate() {
        let start = (first + offset) * columns;
        let end = (start + columns).min(agents.len());
        let cells = Layout::horizontal(vec![Constraint::Fill(1); end - start]).split(*row_area);
        for (index, cell) in (start..end).zip(cells.iter()) {
            draw_agent_pane(frame, app, &agents[index], index == app.selected, *cell);
        }
    }
}

fn draw_agent_pane(
    frame: &mut ratatui::Frame<'_>,
    app: &App,
    agent: &Value,
    selected: bool,
    area: Rect,
) {
    let id = str_field(agent, "id");
    let status = str_field(agent, "status");
    let mut status_style = Style::default().fg(status_role(&status).into());
    if app.flashing(&id) {
        status_style = status_style.add_modifier(Modifier::REVERSED | Modifier::BOLD);
    }
    let mut block = panel(Line::from(vec![
        // Reset, so the title does not take the border color.
        bold(format!(" {id} "), Role::Agent),
        Span::styled(format!("{status} "), status_style),
    ]));
    if selected {
        block = block
            .border_type(BorderType::Thick)
            .border_style(Style::default().fg(Role::Accent.into()));
    }
    let inner = block.inner(area);
    frame.render_widget(block, area);
    let lines = app.transcripts.tail(
        &id,
        inner.width,
        usize::from(inner.height),
        PANE_RESULT_LINES,
    );
    frame.render_widget(live_text(lines), inner);
}

fn live_text(lines: Vec<Line<'static>>) -> Paragraph<'static> {
    if lines.is_empty() {
        Paragraph::new("no output yet").style(Style::default().fg(Role::Muted.into()))
    } else {
        Paragraph::new(lines)
    }
}

/// Draw the live pane, holding its position when output arrives while scrolled up.
fn draw_live(
    frame: &mut ratatui::Frame<'_>,
    detail: &mut Detail,
    transcripts: &Transcripts,
    area: Rect,
) {
    let mut block = panel(pane_tabs(Pane::Live));
    let inner = block.inner(area);
    let height = usize::from(inner.height);

    let received = transcripts.received(&detail.agent_id);
    if detail.scroll > 0 {
        let new = received - detail.seen;
        detail.scroll += transcripts.height_of_newest(&detail.agent_id, new, inner.width);
    }
    detail.seen = received;
    detail.page = height.max(1);

    let mut lines = transcripts.tail(
        &detail.agent_id,
        inner.width,
        height + detail.scroll,
        usize::MAX,
    );
    detail.scroll = detail.scroll.min(lines.len().saturating_sub(height));
    lines.truncate(height);

    if detail.scroll > 0 {
        block = block.title_bottom(bold(
            format!(" {} lines below, end to follow ", detail.scroll),
            Role::Accent,
        ));
    }
    frame.render_widget(block, area);
    frame.render_widget(live_text(lines), inner);
}

fn draw_prompt(frame: &mut ratatui::Frame<'_>, detail: &Detail, area: Rect) {
    let title = match &detail.notice {
        Some((true, text)) => Line::from(strong(text.as_str())),
        Some((false, text)) => Line::from(bold(text.as_str(), Role::Error)),
        None => Line::from(vec![
            dim("prompt "),
            bold(detail.agent_id.as_str(), Role::Agent),
        ]),
    };
    let mut block = panel(title);
    if detail.editing {
        block = block.border_style(Style::default().fg(Role::Accent.into()));
    }
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if !detail.editing && detail.draft.is_empty() {
        frame.render_widget(
            Paragraph::new(Line::from(vec![
                dim("press "),
                bold("i", Role::Key),
                dim(" to write to this agent"),
            ])),
            inner,
        );
        return;
    }

    // Show the end of a long draft, leaving a column for the cursor.
    let room = usize::from(inner.width.saturating_sub(1));
    let mut used = 0;
    let mut shown: Vec<char> = Vec::new();
    for ch in detail.draft.chars().rev() {
        let ch = if ch == '\n' { '⏎' } else { ch };
        let Some(width) = ch.width() else { continue };
        if used + width > room {
            break;
        }
        used += width;
        shown.push(ch);
    }
    frame.render_widget(
        Paragraph::new(shown.iter().rev().collect::<String>()),
        inner,
    );
    if detail.editing {
        frame.set_cursor_position(Position::new(inner.x + used as u16, inner.y));
    }
}

fn draw_swarm(frame: &mut ratatui::Frame<'_>, app: &mut App, area: Rect) {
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
        let mut style = Style::default().fg(status_role(&status).into());
        if flash {
            style = style.add_modifier(Modifier::BOLD | Modifier::REVERSED);
        } else if status == "waking" {
            style = style.add_modifier(Modifier::BOLD);
        }
        let last_run = str_field(&agent, "last_run_status");
        let name = str_field(&agent, "display_name");
        Row::new(vec![
            Cell::from(bold(id, Role::Agent)),
            Cell::from(status).style(style),
            Cell::from(count(num(&agent, "claimed_task_count"))),
            Cell::from(count(num(&agent, "subscription_count"))),
            Cell::from(tagged(last_run.clone(), outcome_role(&last_run))),
            Cell::from(name),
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
            .style(Style::default().fg(Role::Muted.into())),
    )
    .block(panel("agents"))
    .highlight_symbol(bold("▶ ", Role::Accent))
    .row_highlight_style(
        Style::default()
            .bg(Role::Selection.into())
            .add_modifier(Modifier::BOLD),
    );

    frame.render_stateful_widget(table, area, &mut app.table);
}

fn draw_detail(frame: &mut ratatui::Frame<'_>, app: &mut App, area: Rect) {
    let Some(view) = &mut app.detail else {
        return;
    };
    let detail = &view.data;
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(4),
            Constraint::Min(3),
            Constraint::Length(3),
        ])
        .split(area);

    let status = detail
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("idle");
    let id = view.agent_id.clone();
    let last_run = opt_field(detail, "last_run_status");
    let summary = Paragraph::new(vec![
        Line::from(vec![
            bold(id, Role::Agent),
            Span::raw("  "),
            bold(status, status_role(status)),
        ]),
        Line::from(vec![
            dim("claimed "),
            count(num(detail, "claimed_task_count")),
            dim("   subscriptions "),
            count(num(detail, "subscription_count")),
            dim(format!(
                "   last run {} (",
                opt_field(detail, "last_run_at")
            )),
            tagged(last_run.clone(), outcome_role(&last_run)),
            dim(")"),
        ]),
    ])
    .block(panel("agent"));
    frame.render_widget(summary, chunks[0]);

    draw_prompt(frame, view, chunks[2]);
    let detail = &view.data;
    let body = match view.pane {
        Pane::Live => {
            draw_live(frame, view, &app.transcripts, chunks[1]);
            return;
        }
        Pane::Tasks => render_tasks(detail.get("tasks")),
        Pane::Posts => render_posts(detail.get("posts")),
        Pane::Subscriptions => render_subscriptions(detail.get("subscriptions")),
        Pane::Runs => render_runs(detail.get("runs")),
    };
    frame.render_widget(
        Paragraph::new(body)
            .wrap(Wrap { trim: false })
            .block(panel(pane_tabs(view.pane))),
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
            let role = outcome_role(&status);
            Line::from(vec![
                Span::raw(str_field(task, "id")),
                Span::raw("  "),
                bold(status, role),
                dim("  thread "),
                tagged(thread, Role::Thread),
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
        let role = kind_role(&kind);
        lines.push(Line::from(vec![
            dim(format!("#{} ", num(post, "id"))),
            bold(kind, role),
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
            Line::from(vec![
                dim("thread "),
                tagged(str_field(item, "thread_id"), Role::Thread),
                dim("  last_read "),
                count(num(item, "last_read")),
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
            let role = outcome_role(&status);
            Line::from(vec![
                dim(str_field(run, "created_at")),
                Span::raw("  "),
                bold(status, role),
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

#[cfg(test)]
mod tests {
    use ratatui::backend::TestBackend;

    use ratatui::style::Color;

    use super::*;

    fn app() -> App {
        let agent = |id: &str, status: &str| json!({"id": id, "status": status});
        let mut app = App::new(theme::load(theme::TERMINAL).expect("themes").0, 0);
        app.set_snapshot(json!({
            "agents": [agent("architecture", "waking"), agent("review", "idle"), agent("ui", "idle")],
            "tasks": {"open": 1, "claimed": 1, "done": 0, "failed": 0}
        }));
        app.transcripts.ingest(&json!({"items": [
            {"id": 1, "agent_id": "architecture", "kind": "thinking", "body": "the lease is too short"},
            {"id": 2, "agent_id": "review", "kind": "tool", "body": "Bash cargo test"},
        ]}));
        app
    }

    fn render(app: &mut App) -> String {
        let mut terminal = Terminal::new(TestBackend::new(100, 30)).expect("test terminal");
        terminal.draw(|frame| draw(frame, app)).expect("draw");
        let buffer = terminal.backend().buffer();
        buffer
            .content()
            .chunks(usize::from(buffer.area.width))
            .map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>() + "\n")
            .collect()
    }

    fn press(app: &mut App, code: KeyCode) -> Action {
        app.on_key(KeyEvent::new(code, KeyModifiers::NONE))
    }

    fn type_text(app: &mut App, text: &str) {
        for ch in text.chars() {
            assert_eq!(press(app, KeyCode::Char(ch)), Action::None);
        }
    }

    #[test]
    fn list_shows_agent_status() {
        let rendered = render(&mut app());
        for expected in ["corkboard swarm", "architecture", "waking"] {
            assert!(rendered.contains(expected), "{rendered}");
        }
    }

    #[test]
    fn v_switches_to_panes_showing_every_agent_live() {
        let mut app = app();
        press(&mut app, KeyCode::Char('v'));
        let rendered = render(&mut app);
        for expected in [
            "the lease is too short",
            "Bash cargo test",
            " ui ",
            "no output yet",
        ] {
            assert!(rendered.contains(expected), "{rendered}");
        }
        // Two columns: right then down stays put because the last row has one pane.
        press(&mut app, KeyCode::Right);
        press(&mut app, KeyCode::Down);
        assert_eq!(app.selected_agent_id().as_deref(), Some("review"));
        press(&mut app, KeyCode::Left);
        press(&mut app, KeyCode::Down);
        assert_eq!(app.selected_agent_id().as_deref(), Some("ui"));
        press(&mut app, KeyCode::Esc);
        assert!(app.overview == Overview::List);
    }

    #[test]
    fn detail_opens_live_and_returns_to_the_view_it_came_from() {
        let mut app = app();
        press(&mut app, KeyCode::Char('v'));
        assert_eq!(press(&mut app, KeyCode::Enter), Action::Refresh);
        let rendered = render(&mut app);
        assert!(rendered.contains("the lease is too short"), "{rendered}");
        assert!(!rendered.contains("Bash cargo test"), "{rendered}");
        press(&mut app, KeyCode::Esc);
        assert!(app.detail.is_none() && app.overview == Overview::Panes);
    }

    #[test]
    fn typing_a_prompt_does_not_trigger_shortcuts() {
        let mut app = app();
        press(&mut app, KeyCode::Enter);
        press(&mut app, KeyCode::Char('i'));
        assert_eq!(press(&mut app, KeyCode::Enter), Action::None, "empty draft");
        type_text(&mut app, "quit rivers 1");
        app.on_paste("\r\nnext");
        let rendered = render(&mut app);
        assert!(rendered.contains("quit rivers 1⏎next"), "{rendered}");
        assert_eq!(press(&mut app, KeyCode::Enter), Action::Prompt);
        press(&mut app, KeyCode::Esc);
        let detail = app.detail.as_ref().expect("detail stays open");
        assert_eq!(detail.draft, "quit rivers 1\nnext");
    }

    #[test]
    fn u_reloads_only_after_an_update_and_not_while_typing() {
        let mut app = app();
        assert_eq!(press(&mut app, KeyCode::Char('u')), Action::None);
        assert!(!render(&mut app).contains("press u to reload"));

        app.update_ready = true;
        assert!(render(&mut app).contains("press u to reload"));
        press(&mut app, KeyCode::Enter);
        press(&mut app, KeyCode::Char('i'));
        type_text(&mut app, "u");
        press(&mut app, KeyCode::Esc);
        assert_eq!(press(&mut app, KeyCode::Char('u')), Action::Reload);
        press(&mut app, KeyCode::Char('m'));
        assert_eq!(press(&mut app, KeyCode::Char('u')), Action::Reload);
    }

    #[test]
    fn message_feed_opens_over_a_view_and_returns_to_it() {
        let mut app = app();
        press(&mut app, KeyCode::Char('v'));
        press(&mut app, KeyCode::Enter);

        press(&mut app, KeyCode::Char('i'));
        type_text(&mut app, "m");
        assert!(app.messages.is_none(), "m is text while editing a prompt");
        press(&mut app, KeyCode::Esc);

        assert_eq!(press(&mut app, KeyCode::Char('m')), Action::Refresh);
        assert!(render(&mut app).contains("no messages"));
        assert_eq!(press(&mut app, KeyCode::Down), Action::LoadOlder);
        assert_eq!(press(&mut app, KeyCode::Esc), Action::None);
        assert!(app.messages.is_none());
        assert!(app.detail.is_some(), "esc returns to the agent");
        press(&mut app, KeyCode::Esc);
        assert!(app.overview == Overview::Panes);
    }

    #[test]
    fn detail_stays_on_its_agent_when_the_list_changes() {
        let mut app = app();
        press(&mut app, KeyCode::Down);
        press(&mut app, KeyCode::Enter);
        app.set_snapshot(json!({"agents": [{"id": "aaa"}, {"id": "bbb"}, {"id": "review"}]}));
        assert_eq!(app.detail.as_ref().expect("detail").agent_id, "review");
        assert_eq!(app.selected_agent_id().as_deref(), Some("review"));
    }

    #[test]
    fn scrolled_output_holds_still_while_more_arrives() {
        let mut app = app();
        let page = |ids: std::ops::Range<i64>| {
            let items: Vec<Value> = ids
                .map(|id| json!({"id": id, "agent_id": "ui", "kind": "text", "body": format!("line {id}.")}))
                .collect();
            json!({ "items": items })
        };
        app.transcripts.ingest(&page(100..200));
        press(&mut app, KeyCode::Down);
        press(&mut app, KeyCode::Down);
        press(&mut app, KeyCode::Enter);
        assert!(render(&mut app).contains("line 199."));
        press(&mut app, KeyCode::PageUp);
        let before = render(&mut app);
        assert!(!before.contains("line 199."), "{before}");
        app.transcripts.ingest(&page(200..210));
        let after = render(&mut app);
        let lines = |text: &str| -> Vec<String> {
            text.lines()
                .filter(|l| l.contains("line 1"))
                .map(ToOwned::to_owned)
                .collect()
        };
        assert_eq!(lines(&before), lines(&after));
        press(&mut app, KeyCode::End);
        assert!(render(&mut app).contains("line 209."));
    }

    #[test]
    fn agent_ids_are_escaped_in_paths() {
        assert_eq!(
            agent_path("a/b ?", "/prompt"),
            "/v1/agents/a%2Fb%20%3F/prompt"
        );
    }

    /// Foreground of the first cell where `needle` is drawn.
    fn color_of(app: &mut App, needle: &str) -> Color {
        let backend = TestBackend::new(120, 30);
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
        panic!("{needle:?} not drawn:\n{}", render(app));
    }

    #[test]
    fn list_colors_only_status_and_failures() {
        let mut app = App::new(theme::load(theme::TERMINAL).expect("themes").0, 0);
        app.snapshot = json!({"agents": [
            {"id": "architecture", "status": "working", "last_run_status": "succeeded"},
            {"id": "review", "status": "idle", "last_run_status": "failed"}
        ]});
        app.error = Some("boom".to_owned());
        assert_eq!(color_of(&mut app, "architecture"), Color::Reset);
        assert_eq!(color_of(&mut app, "working   "), Color::Green);
        assert_eq!(color_of(&mut app, "succeeded"), Color::DarkGray);
        assert_eq!(color_of(&mut app, "failed   "), Color::Red);
        assert_eq!(color_of(&mut app, "error: boom"), Color::Red);
    }

    #[test]
    fn detail_panes_color_status_and_keep_multiline_summaries() {
        let mut app = App::new(theme::load(theme::TERMINAL).expect("themes").0, 0);
        let mut detail = Detail::new("architecture".to_owned());
        detail.data = json!({
            "status": "working",
            "tasks": [{"id": "t1", "status": "claimed", "thread_id": "th1"}],
            "posts": [{"id": 7, "kind": "question", "summary": "first\nsecond"}],
            "runs": [{"event_id": "e1", "status": "failed"}]
        });
        detail.pane = Pane::Tasks;
        app.detail = Some(detail);
        assert_eq!(color_of(&mut app, "working  "), Color::Green);
        assert_eq!(color_of(&mut app, "t1  claimed"), Color::Reset);
        assert_eq!(color_of(&mut app, "claimed  thread"), Color::Reset);
        app.detail.as_mut().expect("detail").pane = Pane::Posts;
        assert_eq!(color_of(&mut app, "question"), Color::Reset);
        color_of(&mut app, "│first ");
        color_of(&mut app, "│second ");
        app.detail.as_mut().expect("detail").pane = Pane::Runs;
        assert_eq!(color_of(&mut app, "failed  e1"), Color::Red);
    }

    #[test]
    fn only_unhealthy_ops_signals_are_red() {
        let mut app = app();
        app.ops = Some(json!({"healthy": false, "signals": {
            "outbox_age": {"healthy": true, "age_secs": 0},
            "dispatcher_lag": {"healthy": false, "lag_secs": null},
            "expired_leases": {"healthy": false, "count": 7},
            "tokens_per_task": {"healthy": true, "max_tokens_spent": 42}
        }}));
        assert_eq!(color_of(&mut app, "0s   dispatcher"), Color::Reset);
        assert_eq!(color_of(&mut app, "-s   expired"), Color::Red);
        assert_eq!(color_of(&mut app, "7   max"), Color::Red);
        assert_eq!(color_of(&mut app, "42"), Color::Reset);
    }

    #[test]
    fn live_panes_color_status_and_failed_prompts() {
        let mut app = app();
        press(&mut app, KeyCode::Char('v'));
        assert_eq!(color_of(&mut app, "review"), Color::Reset);
        assert_eq!(color_of(&mut app, "waking ━"), Color::Yellow);
        press(&mut app, KeyCode::Enter);
        press(&mut app, KeyCode::Char('i'));
        type_text(&mut app, "hello");
        assert_eq!(color_of(&mut app, "hello"), Color::Reset);
        let detail = app.detail.as_mut().expect("detail");
        detail.notice = Some((false, "not sent: nope".to_owned()));
        assert_eq!(color_of(&mut app, "not sent"), Color::Red);
    }

    #[test]
    fn t_restyles_the_screen_but_is_text_in_a_prompt() {
        let mut app = app();
        assert_eq!(color_of(&mut app, "waking   "), Color::Yellow);
        press(&mut app, KeyCode::Char('t'));
        assert_eq!(app.theme, 1);
        let mut terminal = Terminal::new(TestBackend::new(120, 30)).expect("test terminal");
        terminal.draw(|frame| draw(frame, &mut app)).expect("draw");
        for cell in &terminal.backend().buffer().content {
            assert!(
                matches!((cell.fg, cell.bg), (Color::Rgb(..), Color::Rgb(..))),
                "unthemed cell {cell:?}"
            );
        }
        press(&mut app, KeyCode::Enter);
        press(&mut app, KeyCode::Char('i'));
        type_text(&mut app, "t");
        assert_eq!(app.theme, 1);
        press(&mut app, KeyCode::Esc);
        app.theme = app.themes.len() - 1;
        press(&mut app, KeyCode::Char('t'));
        assert_eq!(app.theme, 0, "wraps around");
    }
}
