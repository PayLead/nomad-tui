mod nomad;

use anyhow::Result;
use crossterm::{
    event::{DisableMouseCapture, EnableMouseCapture, Event, EventStream, KeyCode, KeyEventKind},
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use futures_util::StreamExt;
use nomad::{Allocation, Deployment, Job, NomadClient};
use ratatui::{
    Frame, Terminal,
    backend::CrosstermBackend,
    layout::{Constraint, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{
        Block, Borders, Cell, Clear, List, ListItem, ListState, Paragraph, Row, Table, TableState,
        Tabs,
    },
};
use std::{
    collections::VecDeque,
    io,
    time::{Duration, Instant},
};
use tokio::sync::mpsc;

/// How many log lines to keep in the monitor buffer.
const MONITOR_MAX_LINES: usize = 500;
/// Seconds to wait before reconnecting to the monitor stream after it drops.
const MONITOR_RECONNECT_SECS: u64 = 5;

#[derive(PartialEq)]
enum ActivePane {
    Deployments,
    DeploymentAllocations,
    Jobs,
    Allocations,
    Monitor,
}

enum Modal {
    None,
    NamespaceSelector,
}

struct App {
    // Deployments
    deployments: Vec<Deployment>,
    deployments_table_state: TableState,
    deployments_last_refresh: Instant,
    deployments_filter_running: bool,

    // Jobs
    jobs: Vec<Job>,
    jobs_table_state: TableState,
    jobs_last_refresh: Instant,
    selected_namespace: String,

    // Allocations (job or deployment)
    allocations: Vec<Allocation>,
    allocations_table_state: TableState,
    allocations_last_refresh: Instant,
    current_job: Option<Job>,
    current_deployment: Option<Deployment>,

    // Monitor
    monitor_lines: VecDeque<String>,
    monitor_list_state: ListState,
    monitor_auto_scroll: bool,

    // Namespace popup
    modal: Modal,
    namespaces: Vec<String>,
    namespace_list_state: ListState,
    namespaces_loaded: bool,
    namespaces_need_load: bool,

    // General
    active_pane: ActivePane,
    error: Option<String>,
    refresh_interval_secs: u64,
}

impl App {
    fn new(default_namespace: String) -> Self {
        let expired = Instant::now() - Duration::from_secs(60);
        Self {
            deployments: vec![],
            deployments_table_state: TableState::default(),
            deployments_last_refresh: expired,
            deployments_filter_running: true,
            jobs: vec![],
            jobs_table_state: TableState::default(),
            jobs_last_refresh: expired,
            selected_namespace: default_namespace,
            allocations: vec![],
            allocations_table_state: TableState::default(),
            allocations_last_refresh: expired,
            current_job: None,
            current_deployment: None,
            monitor_lines: VecDeque::new(),
            monitor_list_state: ListState::default(),
            monitor_auto_scroll: true,
            modal: Modal::None,
            namespaces: vec![],
            namespace_list_state: ListState::default(),
            namespaces_loaded: false,
            namespaces_need_load: false,
            active_pane: ActivePane::Jobs,
            error: None,
            refresh_interval_secs: 10,
        }
    }

    fn last_refresh_elapsed(&self) -> Option<Duration> {
        match self.active_pane {
            ActivePane::Deployments => Some(self.deployments_last_refresh.elapsed()),
            ActivePane::DeploymentAllocations | ActivePane::Allocations => {
                Some(self.allocations_last_refresh.elapsed())
            }
            ActivePane::Jobs => Some(self.jobs_last_refresh.elapsed()),
            ActivePane::Monitor => None,
        }
    }

    fn deployments_next(&mut self) {
        nav_next(&mut self.deployments_table_state, self.deployments.len());
    }

    fn deployments_previous(&mut self) {
        nav_previous(&mut self.deployments_table_state, self.deployments.len());
    }

    fn jobs_next(&mut self) {
        nav_next(&mut self.jobs_table_state, self.jobs.len());
    }

    fn jobs_previous(&mut self) {
        nav_previous(&mut self.jobs_table_state, self.jobs.len());
    }

    fn allocations_next(&mut self) {
        nav_next(&mut self.allocations_table_state, self.allocations.len());
    }

    fn allocations_previous(&mut self) {
        nav_previous(&mut self.allocations_table_state, self.allocations.len());
    }

    fn monitor_scroll_down(&mut self) {
        if self.monitor_lines.is_empty() {
            return;
        }
        let last = self.monitor_lines.len() - 1;
        let i = match self.monitor_list_state.selected() {
            Some(i) => (i + 1).min(last),
            None => 0,
        };
        self.monitor_list_state.select(Some(i));
        self.monitor_auto_scroll = i == last;
    }

    fn monitor_scroll_up(&mut self) {
        if self.monitor_lines.is_empty() {
            return;
        }
        let i = match self.monitor_list_state.selected() {
            Some(i) => i.saturating_sub(1),
            None => 0,
        };
        self.monitor_list_state.select(Some(i));
        self.monitor_auto_scroll = false;
    }

    fn monitor_scroll_end(&mut self) {
        if !self.monitor_lines.is_empty() {
            self.monitor_list_state
                .select(Some(self.monitor_lines.len() - 1));
        }
        self.monitor_auto_scroll = true;
    }

    fn push_monitor_line(&mut self, line: String) {
        if self.monitor_lines.len() >= MONITOR_MAX_LINES {
            self.monitor_lines.pop_front();
            // Adjust selection to stay on same content after front removal.
            if let Some(i) = self.monitor_list_state.selected() {
                self.monitor_list_state.select(Some(i.saturating_sub(1)));
            }
        }
        self.monitor_lines.push_back(line);
        if self.monitor_auto_scroll {
            self.monitor_list_state
                .select(Some(self.monitor_lines.len() - 1));
        }
    }

    fn namespace_next(&mut self) {
        nav_next(&mut self.namespace_list_state, self.namespaces.len());
    }

    fn namespace_previous(&mut self) {
        nav_previous(&mut self.namespace_list_state, self.namespaces.len());
    }

    fn confirm_namespace(&mut self) {
        if let Some(i) = self.namespace_list_state.selected()
            && let Some(ns) = self.namespaces.get(i) {
                self.selected_namespace = ns.clone();
                self.jobs_last_refresh = Instant::now() - Duration::from_secs(60);
            }
        self.modal = Modal::None;
    }

    fn open_namespace_popup(&mut self) {
        self.modal = Modal::NamespaceSelector;
        if !self.namespaces_loaded {
            self.namespaces_need_load = true;
        }
        if let Some(i) = self.namespaces.iter().position(|n| n == &self.selected_namespace) {
            self.namespace_list_state.select(Some(i));
        } else if !self.namespaces.is_empty() {
            self.namespace_list_state.select(Some(0));
        }
    }

    fn open_deployment_allocations(&mut self) {
        let Some(idx) = self.deployments_table_state.selected() else { return };
        let Some(dep) = self.deployments.get(idx) else { return };
        self.current_deployment = Some(dep.clone());
        self.current_job = None;
        self.allocations = vec![];
        self.allocations_table_state = TableState::default();
        self.allocations_last_refresh = Instant::now() - Duration::from_secs(60);
        self.active_pane = ActivePane::DeploymentAllocations;
    }

    /// Open allocations view for the currently selected job.
    fn open_allocations(&mut self) {
        let Some(idx) = self.jobs_table_state.selected() else {
            return;
        };
        let Some(job) = self.jobs.get(idx) else {
            return;
        };
        self.current_job = Some(job.clone());
        self.allocations = vec![];
        self.allocations_table_state = TableState::default();
        self.allocations_last_refresh = Instant::now() - Duration::from_secs(60);
        self.active_pane = ActivePane::Allocations;
    }
}

trait NavState {
    fn get_selected(&self) -> Option<usize>;
    fn set_selected(&mut self, idx: Option<usize>);
}

impl NavState for TableState {
    fn get_selected(&self) -> Option<usize> { self.selected() }
    fn set_selected(&mut self, idx: Option<usize>) { self.select(idx); }
}

impl NavState for ListState {
    fn get_selected(&self) -> Option<usize> { self.selected() }
    fn set_selected(&mut self, idx: Option<usize>) { self.select(idx); }
}

fn nav_next(state: &mut dyn NavState, len: usize) {
    if len == 0 { return; }
    let i = match state.get_selected() {
        Some(i) => (i + 1) % len,
        None => 0,
    };
    state.set_selected(Some(i));
}

fn nav_previous(state: &mut dyn NavState, len: usize) {
    if len == 0 { return; }
    let i = match state.get_selected() {
        Some(i) => if i == 0 { len - 1 } else { i - 1 },
        None => 0,
    };
    state.set_selected(Some(i));
}

fn status_color(status: &str) -> Color {
    match status {
        "successful" | "running" => Color::Green,
        "failed" | "lost" => Color::Red,
        "cancelled" | "dead" | "complete" => Color::Yellow,
        "pending" => Color::Cyan,
        _ => Color::White,
    }
}

fn log_level_color(line: &str) -> Color {
    if line.contains("[ERROR]") || line.contains("[ERR]") {
        Color::Red
    } else if line.contains("[WARN]") {
        Color::Yellow
    } else if line.contains("[DEBUG]") || line.contains("[TRACE]") {
        Color::DarkGray
    } else {
        Color::White
    }
}

fn centered_rect(percent_x: u16, height: u16, area: Rect) -> Rect {
    let vertical = Layout::vertical([
        Constraint::Fill(1),
        Constraint::Length(height),
        Constraint::Fill(1),
    ])
    .split(area);
    let horizontal = Layout::horizontal([
        Constraint::Percentage((100 - percent_x) / 2),
        Constraint::Percentage(percent_x),
        Constraint::Percentage((100 - percent_x) / 2),
    ])
    .split(vertical[1]);
    horizontal[1]
}

fn ui(frame: &mut Frame, app: &mut App) {
    let area = frame.area();
    let chunks = Layout::vertical([
        Constraint::Length(3), // tabs
        Constraint::Min(0),    // content
        Constraint::Length(1), // help bar
        Constraint::Length(1), // status bar
    ])
    .split(area);

    // Tab bar — Allocations is a sub-view of Jobs, so Jobs tab stays selected
    let tab_index = match app.active_pane {
        ActivePane::Jobs | ActivePane::Allocations => 0,
        ActivePane::Deployments | ActivePane::DeploymentAllocations => 1,
        ActivePane::Monitor => 2,
    };
    let ns_label = format!(" {} ", app.selected_namespace);
    let ns_width = ns_label.len() as u16 + 2; // +2 for borders
    let tab_row = Layout::horizontal([Constraint::Min(0), Constraint::Length(ns_width)])
        .split(chunks[0]);
    let tabs = Tabs::new(vec!["Jobs", "Deployments", "Monitor"])
        .block(Block::default().borders(Borders::ALL).title(" Nomad TUI "))
        .select(tab_index)
        .highlight_style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD));
    frame.render_widget(tabs, tab_row[0]);
    let ns_color = if app.selected_namespace == "prod" { Color::Red } else { Color::Green };
    let ns_widget = Paragraph::new(ns_label)
        .style(Style::default().fg(ns_color).add_modifier(Modifier::BOLD))
        .block(Block::default().borders(Borders::ALL));
    frame.render_widget(ns_widget, tab_row[1]);

    match app.active_pane {
        ActivePane::Deployments => render_deployments(frame, app, chunks[1]),
        ActivePane::DeploymentAllocations => render_deployment_allocations(frame, app, chunks[1]),
        ActivePane::Jobs => render_jobs(frame, app, chunks[1]),
        ActivePane::Allocations => render_allocations(frame, app, chunks[1]),
        ActivePane::Monitor => render_monitor(frame, app, chunks[1]),
    }

    // Help bar
    let show_popup = matches!(app.modal, Modal::NamespaceSelector);
    let help = if show_popup {
        "  \u{2191}/\u{2193} Navigate   Enter Select   Esc Cancel"
    } else {
        match app.active_pane {
            ActivePane::Deployments => {
                "  Tab Switch pane   \u{2191}/\u{2193} Navigate   Enter Allocations   f Filter   r Refresh   q Quit"
            }
            ActivePane::DeploymentAllocations => {
                "  Esc Back   \u{2191}/\u{2193} Navigate   r Refresh   q Quit"
            }
            ActivePane::Jobs => {
                "  Tab Switch pane   \u{2191}/\u{2193} Navigate   Enter Allocations   n Namespace   r Refresh   q Quit"
            }
            ActivePane::Allocations => {
                "  Esc Back   \u{2191}/\u{2193} Navigate   R Restart   r Refresh   q Quit"
            }
            ActivePane::Monitor => {
                "  Tab Switch pane   \u{2191}/\u{2193} Scroll   G End   q Quit"
            }
        }
    };
    frame.render_widget(
        Paragraph::new(help).style(Style::default().fg(Color::DarkGray)),
        chunks[2],
    );

    // Status bar
    let last_refresh_text = match app.last_refresh_elapsed() {
        Some(elapsed) => format!("{}s ago", elapsed.as_secs()),
        None => "streaming".to_string(),
    };
    let status = format!(
        "  Refresh: {}s   Last: {}   +/- to adjust",
        app.refresh_interval_secs, last_refresh_text,
    );
    frame.render_widget(
        Paragraph::new(status).style(Style::default().fg(Color::DarkGray)),
        chunks[3],
    );

    if show_popup {
        render_namespace_popup(frame, app, area);
    }
}

fn render_deployments(frame: &mut Frame, app: &mut App, area: Rect) {
    let header = Row::new(vec![
        Cell::from("Job").style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Cell::from("ID").style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Cell::from("Version")
            .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Cell::from("Namespace")
            .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Cell::from("Status")
            .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Cell::from("Description")
            .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
    ])
    .height(1);

    let rows: Vec<Row> = app
        .deployments
        .iter()
        .map(|d| {
            let short_id = &d.id[..8.min(d.id.len())];
            Row::new(vec![
                Cell::from(d.job_id.clone()),
                Cell::from(short_id.to_string()),
                Cell::from(d.job_version.to_string()),
                Cell::from(d.namespace.clone()),
                Cell::from(Span::styled(
                    d.status.clone(),
                    Style::default().fg(status_color(&d.status)),
                )),
                Cell::from(d.status_description.clone()),
            ])
        })
        .collect();

    let filter_label = if app.deployments_filter_running { " [running] " } else { " [all] " };
    let title = if let Some(err) = &app.error {
        format!(" Deployments — Error: {err} ")
    } else {
        format!(" Deployments ({} total){filter_label}", app.deployments.len())
    };

    let table = Table::new(
        rows,
        [
            Constraint::Percentage(20),
            Constraint::Length(10),
            Constraint::Length(9),
            Constraint::Percentage(15),
            Constraint::Percentage(15),
            Constraint::Fill(1),
        ],
    )
    .header(header)
    .block(Block::default().borders(Borders::ALL).title(title))
    .row_highlight_style(Style::default().add_modifier(Modifier::REVERSED));

    frame.render_stateful_widget(table, area, &mut app.deployments_table_state);
}

fn render_jobs(frame: &mut Frame, app: &mut App, area: Rect) {
    let header = Row::new(vec![
        Cell::from("Name").style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Cell::from("Type").style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Cell::from("Namespace")
            .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Cell::from("Status")
            .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Cell::from("Priority")
            .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Cell::from("Datacenters")
            .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
    ])
    .height(1);

    let rows: Vec<Row> = app
        .jobs
        .iter()
        .map(|j| {
            Row::new(vec![
                Cell::from(j.name.clone()),
                Cell::from(j.job_type.clone()),
                Cell::from(j.namespace.clone()),
                Cell::from(Span::styled(
                    j.status.clone(),
                    Style::default().fg(status_color(&j.status)),
                )),
                Cell::from(j.priority.to_string()),
                Cell::from(j.datacenters.join(", ")),
            ])
        })
        .collect();

    let ns_label = if app.selected_namespace == "*" {
        "all".to_string()
    } else {
        app.selected_namespace.clone()
    };
    let title = if let Some(err) = &app.error {
        format!(" Jobs [{}] — Error: {err} ", ns_label)
    } else {
        format!(" Jobs [{}] ({} total) ", ns_label, app.jobs.len())
    };

    let table = Table::new(
        rows,
        [
            Constraint::Percentage(25),
            Constraint::Percentage(10),
            Constraint::Percentage(15),
            Constraint::Percentage(15),
            Constraint::Length(8),
            Constraint::Fill(1),
        ],
    )
    .header(header)
    .block(Block::default().borders(Borders::ALL).title(title))
    .row_highlight_style(Style::default().add_modifier(Modifier::REVERSED));

    frame.render_stateful_widget(table, area, &mut app.jobs_table_state);
}

fn render_allocations(frame: &mut Frame, app: &mut App, area: Rect) {
    let header = Row::new(vec![
        Cell::from("Name").style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Cell::from("Task Group")
            .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Cell::from("Node")
            .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Cell::from("Client Status")
            .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Cell::from("Desired")
            .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Cell::from("ID").style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
    ])
    .height(1);

    let rows: Vec<Row> = app
        .allocations
        .iter()
        .map(|a| {
            let short_id = &a.id[..8.min(a.id.len())];
            let node = if a.node_name.is_empty() {
                &a.node_id[..8.min(a.node_id.len())]
            } else {
                &a.node_name
            };
            Row::new(vec![
                Cell::from(a.name.clone()),
                Cell::from(a.task_group.clone()),
                Cell::from(node.to_string()),
                Cell::from(Span::styled(
                    a.client_status.clone(),
                    Style::default().fg(status_color(&a.client_status)),
                )),
                Cell::from(a.desired_status.clone()),
                Cell::from(short_id.to_string()),
            ])
        })
        .collect();

    let job_name = app
        .current_job
        .as_ref()
        .map(|j| j.name.as_str())
        .unwrap_or("?");
    let title = if let Some(err) = &app.error {
        format!(" Allocations [{job_name}] — Error: {err} ")
    } else {
        format!(" Allocations [{job_name}] ({} total) ", app.allocations.len())
    };

    let table = Table::new(
        rows,
        [
            Constraint::Percentage(25),
            Constraint::Percentage(15),
            Constraint::Percentage(20),
            Constraint::Percentage(15),
            Constraint::Percentage(10),
            Constraint::Fill(1),
        ],
    )
    .header(header)
    .block(Block::default().borders(Borders::ALL).title(title))
    .row_highlight_style(Style::default().add_modifier(Modifier::REVERSED));

    frame.render_stateful_widget(table, area, &mut app.allocations_table_state);
}

fn render_deployment_allocations(frame: &mut Frame, app: &mut App, area: Rect) {
    let dep_label = app
        .current_deployment
        .as_ref()
        .map(|d| format!("{}@v{}", d.job_id, d.job_version))
        .unwrap_or_else(|| "?".to_string());
    let title = if let Some(err) = &app.error {
        format!(" Allocations [deployment: {dep_label}] — Error: {err} ")
    } else {
        format!(" Allocations [deployment: {dep_label}] ({} total) ", app.allocations.len())
    };

    let header = Row::new(vec![
        Cell::from("Name").style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Cell::from("Task Group")
            .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Cell::from("Node")
            .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Cell::from("Client Status")
            .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Cell::from("Desired")
            .style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        Cell::from("ID").style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
    ])
    .height(1);

    let rows: Vec<Row> = app
        .allocations
        .iter()
        .map(|a| {
            let short_id = &a.id[..8.min(a.id.len())];
            let node = if a.node_name.is_empty() {
                &a.node_id[..8.min(a.node_id.len())]
            } else {
                &a.node_name
            };
            Row::new(vec![
                Cell::from(a.name.clone()),
                Cell::from(a.task_group.clone()),
                Cell::from(node.to_string()),
                Cell::from(Span::styled(
                    a.client_status.clone(),
                    Style::default().fg(status_color(&a.client_status)),
                )),
                Cell::from(a.desired_status.clone()),
                Cell::from(short_id.to_string()),
            ])
        })
        .collect();

    let table = Table::new(
        rows,
        [
            Constraint::Percentage(25),
            Constraint::Percentage(15),
            Constraint::Percentage(20),
            Constraint::Percentage(15),
            Constraint::Percentage(10),
            Constraint::Fill(1),
        ],
    )
    .header(header)
    .block(Block::default().borders(Borders::ALL).title(title))
    .row_highlight_style(Style::default().add_modifier(Modifier::REVERSED));

    frame.render_stateful_widget(table, area, &mut app.allocations_table_state);
}

fn render_monitor(frame: &mut Frame, app: &mut App, area: Rect) {
    let items: Vec<ListItem> = app
        .monitor_lines
        .iter()
        .map(|line| {
            let color = log_level_color(line);
            ListItem::new(Line::from(Span::styled(line.clone(), Style::default().fg(color))))
        })
        .collect();

    let title = format!(" Monitor ({} lines) ", app.monitor_lines.len());
    let list = List::new(items)
        .block(Block::default().borders(Borders::ALL).title(title))
        .highlight_style(Style::default().add_modifier(Modifier::REVERSED));

    frame.render_stateful_widget(list, area, &mut app.monitor_list_state);
}

fn render_namespace_popup(frame: &mut Frame, app: &mut App, area: Rect) {
    let items: Vec<ListItem> = if app.namespaces.is_empty() {
        let msg = if app.namespaces_loaded {
            "No namespaces found"
        } else {
            "Loading..."
        };
        vec![ListItem::new(msg)]
    } else {
        app.namespaces
            .iter()
            .map(|ns| ListItem::new(ns.clone()))
            .collect()
    };

    let count = (app.namespaces.len().max(1) as u16).min(15);
    let popup_area = centered_rect(40, count + 4, area);

    frame.render_widget(Clear, popup_area);

    let list = List::new(items)
        .block(
            Block::default()
                .borders(Borders::ALL)
                .title(" Select Namespace "),
        )
        .highlight_style(Style::default().add_modifier(Modifier::REVERSED))
        .highlight_symbol("> ");

    frame.render_stateful_widget(list, popup_area, &mut app.namespace_list_state);
}

/// Background task: streams agent monitor logs and forwards lines to `tx`.
/// Reconnects after `reconnect_secs` when the stream ends or errors.
async fn run_monitor(client: NomadClient, tx: mpsc::Sender<String>, reconnect_secs: u64) {
    loop {
        let send = |msg: String| tx.send(msg);
        let _ = send(format!("--- connecting to {}/v1/agent/monitor ---", client.base_url)).await;
        match stream_monitor_once(&client, &tx).await {
            Ok(()) => {
                let _ = send(format!(
                    "--- stream ended, reconnecting in {reconnect_secs}s ---"
                )).await;
            }
            Err(e) => {
                let _ = send(format!(
                    "--- monitor error: {e}, reconnecting in {reconnect_secs}s ---"
                )).await;
            }
        }
        if tx.is_closed() {
            return;
        }
        tokio::time::sleep(Duration::from_secs(reconnect_secs)).await;
    }
}

async fn stream_monitor_once(
    client: &NomadClient,
    tx: &mpsc::Sender<String>,
) -> anyhow::Result<()> {
    use futures_util::TryStreamExt;
    use tokio::io::{AsyncBufReadExt, BufReader};
    use tokio_util::io::StreamReader;

    let resp = client.monitor_response().await?;
    let byte_stream = resp
        .bytes_stream()
        .map_err(std::io::Error::other);
    let mut lines = BufReader::new(StreamReader::new(byte_stream)).lines();

    while let Some(line) = lines.next_line().await? {
        if !line.trim().is_empty() && tx.send(line).await.is_err() {
            return Ok(());
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let client = NomadClient::from_env()?;

    let (monitor_tx, mut monitor_rx) = mpsc::channel::<String>(256);
    tokio::spawn(run_monitor(client.clone(), monitor_tx, MONITOR_RECONNECT_SECS));

    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen, EnableMouseCapture)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let mut app = App::new(client.default_namespace.clone());
    let tick_rate = Duration::from_millis(250);
    let mut event_stream = EventStream::new();

    loop {
        let refresh_interval = Duration::from_secs(app.refresh_interval_secs);

        // Drain monitor channel
        while let Ok(line) = monitor_rx.try_recv() {
            app.push_monitor_line(line);
        }

        // Refresh deployments
        if app.active_pane == ActivePane::Deployments
            && app.deployments_last_refresh.elapsed() >= refresh_interval
        {
            match client.list_deployments(&app.selected_namespace).await {
                Ok(mut deployments) => {
                    deployments.sort_unstable_by(|a, b| b.create_index.cmp(&a.create_index));
                    app.deployments = if app.deployments_filter_running {
                        deployments.into_iter().filter(|d| d.status == "running").collect()
                    } else {
                        deployments
                    };
                    app.error = None;
                    if app.deployments_table_state.selected().is_none()
                        && !app.deployments.is_empty()
                    {
                        app.deployments_table_state.select(Some(0));
                    }
                }
                Err(e) => app.error = Some(e.to_string()),
            }
            app.deployments_last_refresh = Instant::now();
        }

        // Refresh jobs
        if app.active_pane == ActivePane::Jobs
            && app.jobs_last_refresh.elapsed() >= refresh_interval
        {
            match client.list_jobs(&app.selected_namespace.clone()).await {
                Ok(jobs) => {
                    app.jobs = jobs;
                    app.error = None;
                    if app.jobs_table_state.selected().is_none() && !app.jobs.is_empty() {
                        app.jobs_table_state.select(Some(0));
                    }
                }
                Err(e) => app.error = Some(e.to_string()),
            }
            app.jobs_last_refresh = Instant::now();
        }

        // Refresh allocations
        if app.active_pane == ActivePane::Allocations
            && app.allocations_last_refresh.elapsed() >= refresh_interval
        {
            if let Some(job) = &app.current_job.clone() {
                match client.list_job_allocations(&job.id, &job.namespace).await {
                    Ok(allocs) => {
                        app.allocations = allocs;
                        app.error = None;
                        if app.allocations_table_state.selected().is_none()
                            && !app.allocations.is_empty()
                        {
                            app.allocations_table_state.select(Some(0));
                        }
                    }
                    Err(e) => app.error = Some(e.to_string()),
                }
            }
            app.allocations_last_refresh = Instant::now();
        }

        // Refresh deployment allocations
        if app.active_pane == ActivePane::DeploymentAllocations
            && app.allocations_last_refresh.elapsed() >= refresh_interval
        {
            if let Some(dep) = &app.current_deployment.clone() {
                match client.list_deployment_allocations(&dep.id).await {
                    Ok(allocs) => {
                        app.allocations = allocs;
                        app.error = None;
                        if app.allocations_table_state.selected().is_none()
                            && !app.allocations.is_empty()
                        {
                            app.allocations_table_state.select(Some(0));
                        }
                    }
                    Err(e) => app.error = Some(e.to_string()),
                }
            }
            app.allocations_last_refresh = Instant::now();
        }

        // Load namespaces for the popup
        if app.namespaces_need_load {
            match client.list_namespaces().await {
                Ok(namespaces) => {
                    let mut names: Vec<String> =
                        namespaces.into_iter().map(|n| n.name).collect();
                    names.sort();
                    names.insert(0, "*".to_string());
                    let selected_idx = names
                        .iter()
                        .position(|n| n == &app.selected_namespace)
                        .unwrap_or(0);
                    app.namespaces = names;
                    app.namespaces_loaded = true;
                    app.namespace_list_state.select(Some(selected_idx));
                }
                Err(e) => app.error = Some(e.to_string()),
            }
            app.namespaces_need_load = false;
        }

        terminal.draw(|f| ui(f, &mut app))?;

        tokio::select! {
            maybe_event = event_stream.next() => {
                let Some(Ok(Event::Key(key))) = maybe_event else { continue };
                if key.kind != KeyEventKind::Press {
                    continue;
                }
                let popup_open = matches!(app.modal, Modal::NamespaceSelector);
                if popup_open {
                    match key.code {
                        KeyCode::Esc => app.modal = Modal::None,
                        KeyCode::Enter => app.confirm_namespace(),
                        KeyCode::Down | KeyCode::Char('j') => app.namespace_next(),
                        KeyCode::Up | KeyCode::Char('k') => app.namespace_previous(),
                        _ => {}
                    }
                } else {
                    match key.code {
                        KeyCode::Char('q') => break,
                        KeyCode::Esc => match app.active_pane {
                            ActivePane::Allocations => app.active_pane = ActivePane::Jobs,
                            ActivePane::DeploymentAllocations => app.active_pane = ActivePane::Deployments,
                            _ => break,
                        },
                        KeyCode::Tab => {
                            app.active_pane = match app.active_pane {
                                ActivePane::Jobs | ActivePane::Allocations => ActivePane::Deployments,
                                ActivePane::Deployments | ActivePane::DeploymentAllocations => ActivePane::Monitor,
                                ActivePane::Monitor => ActivePane::Jobs,
                            };
                        }
                        KeyCode::Down | KeyCode::Char('j') => match app.active_pane {
                            ActivePane::Deployments => app.deployments_next(),
                            ActivePane::DeploymentAllocations => app.allocations_next(),
                            ActivePane::Jobs => app.jobs_next(),
                            ActivePane::Allocations => app.allocations_next(),
                            ActivePane::Monitor => app.monitor_scroll_down(),
                        },
                        KeyCode::Up | KeyCode::Char('k') => match app.active_pane {
                            ActivePane::Deployments => app.deployments_previous(),
                            ActivePane::DeploymentAllocations => app.allocations_previous(),
                            ActivePane::Jobs => app.jobs_previous(),
                            ActivePane::Allocations => app.allocations_previous(),
                            ActivePane::Monitor => app.monitor_scroll_up(),
                        },
                        KeyCode::Char('G') => {
                            if app.active_pane == ActivePane::Monitor {
                                app.monitor_scroll_end();
                            }
                        }
                        KeyCode::Enter => {
                            if app.active_pane == ActivePane::Jobs {
                                app.open_allocations();
                            } else if app.active_pane == ActivePane::Deployments {
                                app.open_deployment_allocations();
                            }
                        }
                        KeyCode::Char('f') => {
                            if app.active_pane == ActivePane::Deployments {
                                app.deployments_filter_running = !app.deployments_filter_running;
                                app.deployments_table_state = TableState::default();
                                app.deployments_last_refresh -= refresh_interval;
                            }
                        }
                        KeyCode::Char('r') => match app.active_pane {
                            ActivePane::Deployments => {
                                app.deployments_last_refresh -= refresh_interval
                            }
                            ActivePane::DeploymentAllocations | ActivePane::Allocations => {
                                app.allocations_last_refresh -= refresh_interval
                            }
                            ActivePane::Jobs => app.jobs_last_refresh -= refresh_interval,
                            ActivePane::Monitor => {}
                        },
                        KeyCode::Char('+') | KeyCode::Char('=') => {
                            app.refresh_interval_secs =
                                (app.refresh_interval_secs + 5).min(300);
                        }
                        KeyCode::Char('-') => {
                            app.refresh_interval_secs =
                                (app.refresh_interval_secs.saturating_sub(5)).max(5);
                        }
                        KeyCode::Char('n') => {
                            if app.active_pane == ActivePane::Jobs {
                                app.open_namespace_popup();
                            }
                        }
                        KeyCode::Char('R') => {
                            if app.active_pane == ActivePane::Allocations
                                && let Some(idx) = app.allocations_table_state.selected()
                                && let Some(alloc) = app.allocations.get(idx) {
                                    let alloc_id = alloc.id.clone();
                                    match client.restart_allocation(&alloc_id).await {
                                        Ok(()) => app.error = None,
                                        Err(e) => app.error = Some(e.to_string()),
                                    }
                                }
                        }
                        _ => {}
                    }
                }
            }
            _ = tokio::time::sleep(tick_rate) => {}
        }
    }

    disable_raw_mode()?;
    execute!(
        terminal.backend_mut(),
        LeaveAlternateScreen,
        DisableMouseCapture
    )?;
    terminal.show_cursor()?;

    Ok(())
}
