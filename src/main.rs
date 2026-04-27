use std::collections::HashMap;
use std::collections::VecDeque;
use std::convert::Infallible;
use std::io;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_stream::stream;
use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use crossterm::execute;
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};
use ratatui::layout::{Constraint, Direction, Layout};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Paragraph, Wrap};
use ratatui::{Frame, Terminal};
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

const MAX_LOG_LINES: usize = 500;

#[derive(Clone)]
struct AppState {
    connections: Arc<Mutex<HashMap<String, mpsc::UnboundedSender<String>>>>,
    ui_tx: mpsc::UnboundedSender<UiEvent>,
    active_connections: Arc<AtomicUsize>,
    next_connection_id: Arc<AtomicU64>,
    next_message_id: Arc<AtomicU64>,
}

enum UiEvent {
    ClientMessage(String),
    Info(String),
    Error(String),
}

struct TerminalGuard;

impl TerminalGuard {
    fn enter() -> io::Result<Self> {
        enable_raw_mode()?;
        execute!(io::stdout(), EnterAlternateScreen)?;
        Ok(Self)
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
        let _ = execute!(io::stdout(), LeaveAlternateScreen);
    }
}

struct ConnectionGuard {
    state: AppState,
    session_id: String,
}

impl ConnectionGuard {
    fn new(state: AppState, session_id: String) -> Self {
        let current = state.active_connections.fetch_add(1, Ordering::SeqCst) + 1;
        let _ = state.ui_tx.send(UiEvent::Info(format!(
            "stream {} opened ({} active)",
            session_id,
            current
        )));
        Self { state, session_id }
    }
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        if let Ok(mut connections) = self.state.connections.lock() {
            connections.remove(&self.session_id);
        }
        let current = self.state.active_connections.fetch_sub(1, Ordering::SeqCst) - 1;
        let _ = self.state.ui_tx.send(UiEvent::Info(format!(
            "stream {} closed ({} active)",
            self.session_id, current
        )));
    }
}

#[derive(Clone)]
enum SendTarget {
    All,
    Session(String),
}

impl SendTarget {
    fn label(&self) -> String {
        match self {
            SendTarget::All => "all".to_string(),
            SendTarget::Session(session_id) => session_id.clone(),
        }
    }
}

struct UiModel {
    input: String,
    logs: VecDeque<Line<'static>>,
    started_at: Instant,
    total_sent: usize,
    total_received: usize,
    target: SendTarget,
}

impl UiModel {
    fn new() -> Self {
        Self {
            input: String::new(),
            logs: VecDeque::new(),
            started_at: Instant::now(),
            total_sent: 0,
            total_received: 0,
            target: SendTarget::All,
        }
    }

    fn add_log(&mut self, line: Line<'static>) {
        self.logs.push_front(line);
        if self.logs.len() > MAX_LOG_LINES {
            self.logs.pop_back();
        }
    }
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let (ui_tx, ui_rx) = mpsc::unbounded_channel::<UiEvent>();

    let app_state = AppState {
        connections: Arc::new(Mutex::new(HashMap::new())),
        ui_tx,
        active_connections: Arc::new(AtomicUsize::new(0)),
        next_connection_id: Arc::new(AtomicU64::new(0)),
        next_message_id: Arc::new(AtomicU64::new(0)),
    };

    let app = Router::new()
        .route("/", get(index))
        .route("/rpc", get(stream_handler).post(rpc_handler))
        .with_state(app_state.clone());

    let listener = TcpListener::bind("0.0.0.0:8080").await?;
    let server_tx = app_state.ui_tx.clone();
    let server = tokio::spawn(async move {
        let _ = server_tx.send(UiEvent::Info(
            "listening on http://0.0.0.0:8080 (GET /rpc stream + Mcp-Session-Id, POST /rpc JSON-RPC with same session id)"
                .to_string(),
        ));
        if let Err(err) = axum::serve(listener, app).await {
            let _ = server_tx.send(UiEvent::Error(format!("server error: {err}")));
        }
    });

    let tui_result = run_ui(app_state, ui_rx).await;
    server.abort();
    tui_result
}

async fn index() -> impl IntoResponse {
    (
        StatusCode::OK,
        "JSON-RPC mock server is running\n- GET /rpc opens stream and returns Mcp-Session-Id header\n- POST /rpc sends JSON-RPC using Mcp-Session-Id header\n",
    )
}

async fn stream_handler(
    State(state): State<AppState>,
    headers: axum::http::HeaderMap,
) -> Response {
    let session_id = headers
        .get("mcp-session-id")
        .and_then(|h| h.to_str().ok())
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| {
            let id = state.next_connection_id.fetch_add(1, Ordering::SeqCst) + 1;
            format!("s-{id}")
        });

    let (connection_tx, mut connection_rx) = mpsc::unbounded_channel::<String>();
    if let Ok(mut connections) = state.connections.lock() {
        connections.insert(session_id.clone(), connection_tx);
    }

    let state_for_stream = state.clone();
    let session_id_for_stream = session_id.clone();

    let message_stream = stream! {
        let _guard = ConnectionGuard::new(state_for_stream.clone(), session_id_for_stream.clone());
        let hello = json!({
            "jsonrpc": "2.0",
            "id": next_message_id(&state_for_stream),
            "method": "server.ready",
            "params": {
                "message": "stream connected",
                "sessionId": session_id_for_stream
            }
        })
        .to_string();
        yield Ok::<Bytes, Infallible>(Bytes::from(format!("{hello}\n")));

        while let Some(message) = connection_rx.recv().await {
            yield Ok(Bytes::from(format!("{message}\n")));
        }
    };

    let mut response = Body::from_stream(message_stream).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json; charset=utf-8"),
    );
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    if let Ok(value) = HeaderValue::from_str(&session_id) {
        response.headers_mut().insert("mcp-session-id", value);
    }
    response
}

async fn rpc_handler(
    State(state): State<AppState>,
    headers: axum::http::HeaderMap,
    body: String,
) -> Response {
    let session_id = headers
        .get("mcp-session-id")
        .and_then(|h| h.to_str().ok())
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let Some(session_id) = session_id else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "jsonrpc": "2.0",
                "error": {
                    "code": -32600,
                    "message": "invalid request: missing Mcp-Session-Id header"
                },
                "id": Value::Null
            })),
        )
            .into_response();
    };

    let has_session = if let Ok(connections) = state.connections.lock() {
        connections.contains_key(&session_id)
    } else {
        false
    };
    if !has_session {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "jsonrpc": "2.0",
                "error": {
                    "code": -32600,
                    "message": format!("invalid request: unknown Mcp-Session-Id {session_id}")
                },
                "id": Value::Null
            })),
        )
            .into_response();
    }

    let _ = state
        .ui_tx
        .send(UiEvent::ClientMessage(format!("[{session_id}] {body}")));

    let parsed: Result<Value, _> = serde_json::from_str(&body);
    let value = match parsed {
        Ok(v) => v,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "jsonrpc": "2.0",
                    "error": {
                        "code": -32700,
                        "message": format!("parse error: {err}")
                    },
                    "id": Value::Null
                })),
            )
                .into_response();
        }
    };

    let is_jsonrpc = value
        .get("jsonrpc")
        .and_then(Value::as_str)
        .map(|v| v == "2.0")
        .unwrap_or(false);

    if !is_jsonrpc {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "jsonrpc": "2.0",
                "error": {
                    "code": -32600,
                    "message": "invalid request: expected jsonrpc=2.0"
                },
                "id": value.get("id").cloned().unwrap_or(Value::Null)
            })),
        )
            .into_response();
    }

    let Some(id) = value.get("id").cloned() else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "jsonrpc": "2.0",
                "error": {
                    "code": -32600,
                    "message": "invalid request: id is required"
                },
                "id": Value::Null
            })),
        )
            .into_response();
    };

    (
        StatusCode::OK,
        Json(json!({
            "jsonrpc": "2.0",
            "result": {
                "status": "received"
            },
            "id": id
        })),
    )
        .into_response()
}

fn next_message_id(state: &AppState) -> u64 {
    state.next_message_id.fetch_add(1, Ordering::SeqCst) + 1
}

fn list_session_ids(state: &AppState) -> Vec<String> {
    if let Ok(connections) = state.connections.lock() {
        let mut ids = connections.keys().cloned().collect::<Vec<_>>();
        ids.sort();
        return ids;
    }
    Vec::new()
}

fn send_to_target(state: &AppState, target: &SendTarget, message: &str) -> Result<usize, String> {
    let mut connections = state
        .connections
        .lock()
        .map_err(|_| "failed to lock connection state".to_string())?;

    match target {
        SendTarget::All => {
            let mut delivered = 0;
            let mut stale = Vec::new();
            for (session_id, tx) in &*connections {
                if tx.send(message.to_string()).is_ok() {
                    delivered += 1;
                } else {
                    stale.push(session_id.clone());
                }
            }
            for session_id in stale {
                connections.remove(&session_id);
            }

            if delivered == 0 {
                Err("no active stream connections".to_string())
            } else {
                Ok(delivered)
            }
        }
        SendTarget::Session(session_id) => {
            if let Some(tx) = connections.get(session_id.as_str()) {
                if tx.send(message.to_string()).is_ok() {
                    Ok(1)
                } else {
                    connections.remove(session_id.as_str());
                    Err(format!("session {session_id} is not available"))
                }
            } else {
                Err(format!("unknown session id {session_id}"))
            }
        }
    }
}

fn normalize_outbound_json(state: &AppState, raw: &str) -> Result<String, String> {
    let mut value: Value =
        serde_json::from_str(raw).map_err(|err| format!("invalid json payload: {err}"))?;

    match &mut value {
        Value::Object(map) => {
            ensure_object_has_rpc_defaults(state, map);
        }
        Value::Array(items) => {
            if items.is_empty() {
                return Err("json-rpc batch cannot be empty".to_string());
            }
            for item in items {
                let Value::Object(map) = item else {
                    return Err("json-rpc batch items must be objects".to_string());
                };
                ensure_object_has_rpc_defaults(state, map);
            }
        }
        _ => {
            return Err("json-rpc payload must be an object or batch array".to_string());
        }
    }

    serde_json::to_string(&value).map_err(|err| format!("failed to encode payload: {err}"))
}

fn ensure_object_has_rpc_defaults(state: &AppState, map: &mut serde_json::Map<String, Value>) {
    if !map.contains_key("jsonrpc") {
        map.insert("jsonrpc".to_string(), Value::String("2.0".to_string()));
    }
    if !map.contains_key("id") {
        map.insert("id".to_string(), Value::from(next_message_id(state)));
    }
}

fn parse_target(raw: &str) -> Option<SendTarget> {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("all") {
        return Some(SendTarget::All);
    }

    if trimmed.is_empty() {
        None
    } else {
        Some(SendTarget::Session(trimmed.to_string()))
    }
}

fn handle_slash_command(state: &AppState, model: &mut UiModel, line: &str) {
    let trimmed = line.trim();

    if trimmed == "/help" {
        model.add_log(log_line(
            "INFO",
            "commands: /help, /list, /target <all|session-id>, /send <all|session-id> <json>",
            Color::Yellow,
        ));
        return;
    }

    if trimmed == "/list" {
        let ids = list_session_ids(state);
        if ids.is_empty() {
            model.add_log(log_line("INFO", "no active sessions", Color::Yellow));
        } else {
            model.add_log(log_line(
                "INFO",
                &format!(
                    "active sessions: {}",
                    ids.iter()
                        .map(|id| id.to_string())
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
                Color::Yellow,
            ));
        }
        return;
    }

    if let Some(arg) = trimmed.strip_prefix("/target ") {
        match parse_target(arg.trim()) {
            Some(SendTarget::All) => {
                model.target = SendTarget::All;
                model.add_log(log_line(
                    "INFO",
                    "target set to all sessions",
                    Color::Yellow,
                ));
            }
            Some(SendTarget::Session(session_id)) => {
                let exists = list_session_ids(state).iter().any(|s| s == &session_id);
                if exists {
                    model.target = SendTarget::Session(session_id.clone());
                    model.add_log(log_line(
                        "INFO",
                        &format!("target set to session {session_id}"),
                        Color::Yellow,
                    ));
                } else {
                    model.add_log(log_line(
                        "ERROR",
                        &format!("unknown session id {session_id}"),
                        Color::Red,
                    ));
                }
            }
            None => {
                model.add_log(log_line(
                    "ERROR",
                    "usage: /target <all|session-id>",
                    Color::Red,
                ));
            }
        }
        return;
    }

    if let Some(rest) = trimmed.strip_prefix("/send ") {
        let mut parts = rest.trim().splitn(2, ' ');
        let target_arg = parts.next().unwrap_or_default();
        let payload_arg = parts.next().unwrap_or_default().trim();

        let Some(target) = parse_target(target_arg) else {
            model.add_log(log_line(
                "ERROR",
                "usage: /send <all|session-id> <json>",
                Color::Red,
            ));
            return;
        };

        if payload_arg.is_empty() {
            model.add_log(log_line(
                "ERROR",
                "usage: /send <all|session-id> <json>",
                Color::Red,
            ));
            return;
        }

        match normalize_outbound_json(state, payload_arg).and_then(|normalized| {
            send_to_target(state, &target, &normalized).map(|count| (normalized, count))
        }) {
            Ok((normalized, count)) => {
                model.total_sent += count;
                model.add_log(log_line(
                    "SERVER -> CLIENT",
                    &format!("target={} delivered={} {}", target.label(), count, normalized),
                    Color::LightGreen,
                ));
            }
            Err(err) => {
                model.add_log(log_line("ERROR", &err, Color::Red));
            }
        }
        return;
    }

    model.add_log(log_line("ERROR", "unknown command, use /help", Color::Red));
}

fn handle_input_line(state: &AppState, model: &mut UiModel, input: &str) {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return;
    }

    if trimmed.starts_with('/') {
        handle_slash_command(state, model, trimmed);
        return;
    }

    match normalize_outbound_json(state, trimmed).and_then(|normalized| {
        send_to_target(state, &model.target, &normalized).map(|count| (normalized, count))
    }) {
        Ok((normalized, count)) => {
            model.total_sent += count;
            model.add_log(log_line(
                "SERVER -> CLIENT",
                &format!(
                    "target={} delivered={} {}",
                    model.target.label(),
                    count,
                    normalized
                ),
                Color::LightGreen,
            ));
        }
        Err(err) => {
            model.add_log(log_line("ERROR", &err, Color::Red));
        }
    }
}

async fn run_ui(state: AppState, mut ui_rx: mpsc::UnboundedReceiver<UiEvent>) -> io::Result<()> {
    let _guard = TerminalGuard::enter()?;
    let backend = ratatui::backend::CrosstermBackend::new(io::stdout());
    let mut terminal = Terminal::new(backend)?;
    terminal.clear()?;

    let mut model = UiModel::new();
    let mut tick = tokio::time::interval(Duration::from_millis(100));

    loop {
        while let Ok(event) = ui_rx.try_recv() {
            match event {
                UiEvent::ClientMessage(raw) => {
                    model.total_received += 1;
                    model.add_log(log_line("CLIENT -> SERVER", &raw, Color::LightBlue));
                }
                UiEvent::Info(message) => {
                    model.add_log(log_line("INFO", &message, Color::Yellow));
                }
                UiEvent::Error(message) => {
                    model.add_log(log_line("ERROR", &message, Color::Red));
                }
            }
        }

        terminal.draw(|frame| draw_ui(frame, &model, &state))?;

        if event::poll(Duration::from_millis(10))?
            && let Event::Key(key) = event::read()?
            && key.kind == KeyEventKind::Press
        {
            match key.code {
                KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                    break;
                }
                KeyCode::Esc => {
                    break;
                }
                KeyCode::Enter => {
                    if !model.input.trim().is_empty() {
                        let submitted = model.input.clone();
                        handle_input_line(&state, &mut model, &submitted);
                        model.input.clear();
                    }
                }
                KeyCode::Backspace => {
                    model.input.pop();
                }
                KeyCode::Char(ch) => {
                    model.input.push(ch);
                }
                _ => {}
            }
        }

        tick.tick().await;
    }

    Ok(())
}

fn draw_ui(frame: &mut Frame, model: &UiModel, state: &AppState) {
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Min(6),
            Constraint::Length(3),
        ])
        .split(frame.area());

    let uptime = model.started_at.elapsed().as_secs();
    let active = state.active_connections.load(Ordering::SeqCst);

    let header = Paragraph::new(Line::from(vec![
        Span::styled(
            "JSON-RPC STREAM MOCK",
            Style::default()
                .fg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw(" | "),
        Span::styled(
            format!("connections: {active}"),
            Style::default()
                .fg(Color::Green)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw(" | "),
        Span::styled(
            format!("target: {}", model.target.label()),
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw(" | "),
        Span::styled(
            format!("in: {}", model.total_received),
            Style::default().fg(Color::LightBlue),
        ),
        Span::raw(" | "),
        Span::styled(
            format!("out: {}", model.total_sent),
            Style::default().fg(Color::LightGreen),
        ),
        Span::raw(" | "),
        Span::raw(format!("uptime: {uptime}s")),
    ]))
    .block(Block::default().borders(Borders::ALL).title("Status"));
    frame.render_widget(header, chunks[0]);

    let log_text: Vec<Line<'static>> = model.logs.iter().cloned().collect();
    let logs = Paragraph::new(log_text)
        .block(Block::default().borders(Borders::ALL).title("Traffic"))
        .wrap(Wrap { trim: false });
    frame.render_widget(logs, chunks[1]);

    let input = Paragraph::new(model.input.as_str()).block(
        Block::default()
            .borders(Borders::ALL)
            .title("JSON-RPC input or slash command: /help /list /target <session-id> /send <session-id> (Esc/Ctrl+C to quit)"),
    );
    frame.render_widget(input, chunks[2]);

    let x = chunks[2].x + 1 + model.input.len() as u16;
    let y = chunks[2].y + 1;
    frame.set_cursor_position((x, y));
}

fn log_line(prefix: &str, content: &str, color: Color) -> Line<'static> {
    let ts = timestamp_secs();
    Line::from(vec![
        Span::styled(
            format!("[{ts}] {prefix}"),
            Style::default().fg(color).add_modifier(Modifier::BOLD),
        ),
        Span::raw(" "),
        Span::raw(content.to_string()),
    ])
}

fn timestamp_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}
