//! The terminal interface: a sidebar of nodes and sessions, one or more
//! session screens side by side, and a status line.

use std::io::stdout;

use crossterm::{
    event::{
        DisableBracketedPaste, EnableBracketedPaste, Event, EventStream, KeyCode, KeyEvent, KeyEventKind, KeyModifiers,
    },
    execute,
};
use futures_util::StreamExt;
use ratatui::{
    buffer::Buffer,
    layout::{Constraint, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Clear, Paragraph},
    DefaultTerminal, Frame,
};
use swarmux_proto::{AgentState, SessionStatus};
use tokio::sync::mpsc;

use crate::{
    keys::{encode_key, encode_paste},
    supervisor::NodeEvent,
    swarm::{InputOutcome, Pane, PaneState, Swarm},
};

/// Shown on a pane whose node cannot be reached.
pub const OFFLINE_BADGE: &str = " OFFLINE - RECONNECTING ";

const SIDEBAR_WIDTH: u16 = 28;
/// Below this width the sidebar is hidden to leave room for the session.
const MIN_WIDTH_FOR_SIDEBAR: u16 = 70;
const PREFIX_HINT: &str =
    "c new · n next waiting · j/k move · 1-9 jump · s split · m mark · b broadcast · x kill · r respawn · d dismiss · ? help · q quit";

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Mode {
    /// Keys go to the focused session.
    #[default]
    Normal,
    /// `Ctrl+a` was pressed; the next key is a command.
    Prefix,
    /// Choosing where and what to launch.
    Picker(Picker),
    ConfirmKill,
    Help,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Picker {
    /// Chosen node, once past the first step.
    node: Option<usize>,
    selected: usize,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Action {
    Continue,
    Quit,
}

/// How many sessions are on screen at once. Every tile is the same size,
/// because a session has one terminal size wherever it is shown.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum Split {
    #[default]
    Single,
    Columns,
    Rows,
    Grid,
}

impl Split {
    const ALL: [Split; 4] = [Split::Single, Split::Columns, Split::Rows, Split::Grid];

    fn name(self) -> &'static str {
        match self {
            Split::Single => "single",
            Split::Columns => "columns",
            Split::Rows => "rows",
            Split::Grid => "grid",
        }
    }

    /// Tiles down and across.
    fn shape(self) -> (u16, u16) {
        match self {
            Split::Single => (1, 1),
            Split::Columns => (1, 2),
            Split::Rows => (2, 1),
            Split::Grid => (2, 2),
        }
    }

    fn tiles(self) -> usize {
        let (down, across) = self.shape();
        usize::from(down * across)
    }

    fn next(self) -> Split {
        let at = Split::ALL.iter().position(|s| *s == self).unwrap_or(0);
        Split::ALL[(at + 1) % Split::ALL.len()]
    }

    /// The sessions on screen: the group of `tiles()` that holds the focus.
    fn visible(self, focus: usize) -> std::ops::Range<usize> {
        let first = focus - focus % self.tiles();
        first..first + self.tiles()
    }
}

#[derive(Default)]
pub struct Ui {
    pub mode: Mode,
    pub split: Split,
    /// A one-off message for the status line, cleared by the next key press.
    flash: Option<String>,
}

impl Ui {
    /// The interface as it was left by the previous run.
    pub fn restore(swarm: &Swarm) -> Ui {
        let saved = swarm.setting("split");
        Ui {
            split: Split::ALL
                .into_iter()
                .find(|s| Some(s.name()) == saved.as_deref())
                .unwrap_or_default(),
            ..Ui::default()
        }
    }

    pub fn on_key(&mut self, key: KeyEvent, swarm: &mut Swarm) -> Action {
        if key.kind == KeyEventKind::Release {
            return Action::Continue;
        }
        self.flash = None;
        swarm.clear_notice();
        let ctrl_a = key.code == KeyCode::Char('a') && key.modifiers == KeyModifiers::CONTROL;

        match std::mem::replace(&mut self.mode, Mode::Normal) {
            Mode::Normal if ctrl_a => self.mode = Mode::Prefix,
            Mode::Normal => {
                let app_cursor = swarm.focused().is_some_and(|p| p.parser.screen().application_cursor());
                if let Some(bytes) = encode_key(key, app_cursor) {
                    self.send(swarm, &bytes);
                }
            }
            Mode::Prefix => return self.on_command(key, ctrl_a, swarm),
            Mode::ConfirmKill => {
                if key.code == KeyCode::Char('y') {
                    swarm.kill_focused();
                }
            }
            Mode::Help => {}
            Mode::Picker(picker) => self.on_picker_key(picker, key, swarm),
        }
        Action::Continue
    }

    pub fn on_paste(&mut self, text: &str, swarm: &mut Swarm) {
        if self.mode == Mode::Normal {
            let bracketed = swarm.focused().is_some_and(|p| p.parser.screen().bracketed_paste());
            self.send(swarm, &encode_paste(text, bracketed));
        }
    }

    fn send(&mut self, swarm: &mut Swarm, bytes: &[u8]) {
        match swarm.input(bytes) {
            InputOutcome::Sent => {}
            InputOutcome::Queued => {
                let queued = swarm.focused().map_or(0, Pane::queued_bytes);
                self.flash = Some(format!("node is offline: {queued} bytes queued until it is back"));
            }
            InputOutcome::Dropped(reason) => self.flash = Some(reason.to_owned()),
        }
    }

    fn on_command(&mut self, key: KeyEvent, ctrl_a: bool, swarm: &mut Swarm) -> Action {
        // Ctrl+a twice sends a literal Ctrl+a to the session.
        if ctrl_a {
            self.send(swarm, &[0x01]);
            return Action::Continue;
        }
        let half_page = swarm
            .focused()
            .map_or(10, |p| (p.parser.screen().size().0.get() / 2).max(1) as isize);
        match key.code {
            KeyCode::Char('q') => return Action::Quit,
            KeyCode::Char('c') => self.open_picker(swarm),
            KeyCode::Char('n') => {
                swarm.focus_next_waiting();
            }
            KeyCode::Char('j') | KeyCode::Down => swarm.focus_next(),
            KeyCode::Char('k') | KeyCode::Up => swarm.focus_prev(),
            KeyCode::Char(c @ '1'..='9') => swarm.focus_index(c as usize - '1' as usize),
            KeyCode::Char('s') => {
                self.split = self.split.next();
                swarm.set_setting("split", self.split.name());
                self.flash = Some(format!("layout: {}", self.split.name()));
            }
            KeyCode::Char('m') => swarm.toggle_mark(),
            KeyCode::Char('b') => swarm.toggle_broadcast(),
            KeyCode::Char('x') if swarm.focused().is_some_and(Pane::is_live) => self.mode = Mode::ConfirmKill,
            KeyCode::Char('x') => self.flash = Some("session is not running".into()),
            KeyCode::Char('r') => swarm.respawn_focused(),
            KeyCode::Char('d') => swarm.dismiss_focused(),
            KeyCode::Char('?') => self.mode = Mode::Help,
            KeyCode::PageUp => swarm.scroll(half_page),
            KeyCode::PageDown => swarm.scroll(-half_page),
            _ => {}
        }
        Action::Continue
    }

    fn open_picker(&mut self, swarm: &mut Swarm) {
        // With a single node there is nothing to choose in the first step.
        let node = (swarm.nodes().len() == 1).then_some(0);
        self.advance_picker(Picker { node, selected: 0 }, swarm);
    }

    /// Show the picker, or launch straight away if only one choice remains.
    fn advance_picker(&mut self, picker: Picker, swarm: &mut Swarm) {
        match picker.node {
            Some(node) if swarm.profiles().count() == 1 => {
                let profile = swarm.profiles().next().unwrap_or_default().to_owned();
                swarm.spawn(node, &profile);
            }
            _ => self.mode = Mode::Picker(picker),
        }
    }

    fn on_picker_key(&mut self, mut picker: Picker, key: KeyEvent, swarm: &mut Swarm) {
        let count = match picker.node {
            None => swarm.nodes().len(),
            Some(_) => swarm.profiles().count(),
        };
        match key.code {
            KeyCode::Esc => return,
            KeyCode::Down | KeyCode::Char('j') => picker.selected = (picker.selected + 1) % count.max(1),
            KeyCode::Up | KeyCode::Char('k') => picker.selected = (picker.selected + count.max(1) - 1) % count.max(1),
            KeyCode::Char(c @ '1'..='9') if (c as usize - '1' as usize) < count => {
                picker.selected = c as usize - '1' as usize;
                return self.choose(picker, swarm);
            }
            KeyCode::Enter => return self.choose(picker, swarm),
            _ => {}
        }
        self.mode = Mode::Picker(picker);
    }

    fn choose(&mut self, picker: Picker, swarm: &mut Swarm) {
        match picker.node {
            None => self.advance_picker(
                Picker {
                    node: Some(picker.selected),
                    selected: 0,
                },
                swarm,
            ),
            Some(node) => {
                let profile = swarm.profiles().nth(picker.selected).map(str::to_owned);
                if let Some(profile) = profile {
                    swarm.spawn(node, &profile);
                }
            }
        }
    }
}

/// Where each part of the interface goes for a terminal of size `area`.
pub struct Areas {
    pub sidebar: Option<Rect>,
    /// Everything right of the sidebar and above the status line.
    pub main: Rect,
    /// One frame per session shown, in reading order.
    pub tiles: Vec<Rect>,
    /// Rows and columns inside a frame: the size sessions are run at.
    pub screen: (u16, u16),
    pub status: Rect,
}

pub fn areas(area: Rect, split: Split) -> Areas {
    let [body, status] = Layout::vertical([Constraint::Min(0), Constraint::Length(1)]).areas(area);
    let (sidebar, main) = if area.width >= MIN_WIDTH_FOR_SIDEBAR {
        let [sidebar, main] = Layout::horizontal([Constraint::Length(SIDEBAR_WIDTH), Constraint::Min(0)]).areas(body);
        (Some(sidebar), main)
    } else {
        (None, body)
    };
    let (down, across) = split.shape();
    let even = |n: u16| vec![Constraint::Ratio(1, u32::from(n)); usize::from(n)];
    let tiles: Vec<Rect> = Layout::vertical(even(down))
        .split(main)
        .iter()
        .flat_map(|row| Layout::horizontal(even(across)).split(*row).to_vec())
        .collect();
    // Rounding can leave tiles a cell apart; sessions get the smallest.
    let inner = |tile: &Rect| Block::bordered().inner(*tile);
    let screen = (
        tiles.iter().map(|t| inner(t).height).min().unwrap_or(0),
        tiles.iter().map(|t| inner(t).width).min().unwrap_or(0),
    );
    Areas {
        sidebar,
        main,
        tiles,
        screen,
        status,
    }
}

/// Label and colour for a pane's state.
fn state_label(pane: &Pane) -> (String, Color) {
    match pane.state {
        PaneState::Pending => ("…".into(), Color::DarkGray),
        PaneState::Lost => ("LOST".into(), Color::Red),
        PaneState::Session(SessionStatus::TerminatedHostReboot) => ("TERMINATED_HOST_REBOOT".into(), Color::Red),
        PaneState::Session(SessionStatus::Exited { code: Some(0) }) => ("DONE".into(), Color::Blue),
        PaneState::Session(SessionStatus::Exited { code: Some(code) }) => (format!("ERROR ({code})"), Color::Red),
        PaneState::Session(SessionStatus::Exited { code: None }) => ("KILLED".into(), Color::Red),
        PaneState::Session(SessionStatus::Live) => match pane.agent_state {
            AgentState::Running => ("RUNNING".into(), Color::Green),
            AgentState::Waiting => ("WAITING".into(), Color::Yellow),
            AgentState::Done => ("DONE".into(), Color::Blue),
            AgentState::Error => ("ERROR".into(), Color::Red),
        },
    }
}

/// The sidebar's label: as [`state_label`], but short, and a session whose
/// node is unreachable is not claimed to be in any state.
fn sidebar_label(pane: &Pane, node_online: bool) -> (String, Color) {
    match pane.state {
        PaneState::Session(SessionStatus::Live) | PaneState::Pending if !node_online => ("OFFLINE".into(), Color::Red),
        PaneState::Session(SessionStatus::TerminatedHostReboot) => ("REBOOTED".into(), Color::Red),
        _ => state_label(pane),
    }
}

pub fn draw(frame: &mut Frame, swarm: &Swarm, ui: &Ui) {
    let areas = areas(frame.area(), ui.split);
    if let Some(sidebar) = areas.sidebar {
        draw_sidebar(frame, sidebar, swarm);
    }
    draw_main(frame, &areas, swarm, ui);
    draw_status(frame, areas.status, swarm, ui);
    match &ui.mode {
        Mode::Picker(picker) => draw_picker(frame, picker, swarm),
        Mode::Help => draw_help(frame),
        _ => {}
    }
}

fn draw_sidebar(frame: &mut Frame, area: Rect, swarm: &Swarm) {
    let mut lines = Vec::new();
    for (index, node) in swarm.nodes().iter().enumerate() {
        let (dot, color, detail) = match (node.online, node.rtt) {
            (true, Some(rtt)) => ("●", Color::Green, format!("{:.0}ms", rtt.as_secs_f64() * 1000.0)),
            (true, None) => ("●", Color::Green, String::new()),
            (false, _) => ("○", Color::Red, "OFFLINE".into()),
        };
        lines.push(Line::from(vec![
            Span::styled(format!("{dot} "), Style::new().fg(color)),
            Span::styled(node.name.clone(), Style::new().add_modifier(Modifier::BOLD)),
            Span::styled(format!(" {detail}"), Style::new().fg(color)),
        ]));
        for (pane_index, pane) in swarm.panes().iter().enumerate().filter(|(_, p)| p.node == index) {
            let (label, color) = sidebar_label(pane, node.online);
            let mut style = Style::new();
            if pane_index == swarm.focus() {
                style = style.add_modifier(Modifier::REVERSED);
            }
            if !node.online {
                style = style.add_modifier(Modifier::DIM);
            }
            let mark = if pane.marked { '*' } else { ' ' };
            lines.push(Line::from(vec![
                Span::styled(format!("{mark}{:>2} {} ", pane_index + 1, pane.name), style),
                Span::styled(label, Style::new().fg(color)),
            ]));
        }
        lines.push(Line::default());
    }
    let header = match swarm.waiting_count() {
        0 => Line::styled(" swarmux", Style::new().add_modifier(Modifier::DIM)),
        n => Line::styled(
            format!(" {n} waiting · Ctrl+a n "),
            Style::new()
                .fg(Color::Black)
                .bg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        ),
    };
    lines.insert(0, header);
    frame.render_widget(Paragraph::new(lines), area);
}

fn draw_main(frame: &mut Frame, areas: &Areas, swarm: &Swarm, ui: &Ui) {
    if swarm.panes().is_empty() {
        let hint = Paragraph::new("No sessions yet. Press Ctrl+a then c to start one.")
            .block(Block::bordered())
            .centered();
        frame.render_widget(hint, areas.main);
        return;
    }
    for (tile, index) in areas.tiles.iter().zip(ui.split.visible(swarm.focus())) {
        if index < swarm.panes().len() {
            draw_pane(frame, *tile, areas.screen, swarm, ui, index);
        } else {
            let empty = Block::bordered().border_style(Style::new().add_modifier(Modifier::DIM));
            frame.render_widget(empty, *tile);
        }
    }
}

/// One session in its frame.
fn draw_pane(frame: &mut Frame, tile: Rect, (rows, cols): (u16, u16), swarm: &Swarm, ui: &Ui, index: usize) {
    let pane = &swarm.panes()[index];
    let node = &swarm.nodes()[pane.node];
    let online = swarm.pane_online(index);
    let focused = index == swarm.focus();
    let (label, color) = state_label(pane);

    // With several sessions on screen, say which number reaches each, and
    // leave the profile out: tiles are narrow and the state matters more.
    let heading = if ui.split == Split::Single {
        format!(" {} @ {} · {} · ", pane.name, node.name, pane.profile)
    } else {
        format!(" {} {} @ {} · ", index + 1, pane.name, node.name)
    };
    let title = Line::from(vec![
        Span::raw(heading),
        Span::styled(label, Style::new().fg(color).add_modifier(Modifier::BOLD)),
        Span::raw(" "),
    ]);
    let mut block = Block::bordered().title(title);
    if ui.split != Split::Single {
        block = block.border_style(if focused {
            Style::new().fg(Color::Cyan).add_modifier(Modifier::BOLD)
        } else {
            Style::new().add_modifier(Modifier::DIM)
        });
    }
    let badge = Style::new()
        .fg(Color::White)
        .bg(Color::Red)
        .add_modifier(Modifier::BOLD);
    // A session that has ended has nothing to reconnect to; say what can be done instead.
    let ended = matches!(
        pane.state,
        PaneState::Lost | PaneState::Session(SessionStatus::Exited { .. } | SessionStatus::TerminatedHostReboot)
    );
    if ended {
        block = block.title_bottom(Line::from(" Ctrl+a r respawn · Ctrl+a d dismiss ").right_aligned());
    } else if !online {
        block = block.title(Line::from(Span::styled(OFFLINE_BADGE, badge)).right_aligned());
        if pane.queued_bytes() > 0 {
            block = block
                .title_bottom(Line::from(format!(" {} bytes of input queued ", pane.queued_bytes())).right_aligned());
        }
    } else if swarm.broadcasting() && swarm.broadcast_targets().contains(&index) {
        block = block.title(Line::from(Span::styled(" BROADCAST ", badge)).right_aligned());
    }
    let scrolled = pane.parser.screen().scrollback();
    if scrolled > 0 {
        block = block.title_bottom(Line::from(format!(" scrolled back {scrolled} lines ")));
    }
    let inner = block.inner(tile);
    frame.render_widget(block, tile);
    let area = Rect {
        height: inner.height.min(rows),
        width: inner.width.min(cols),
        ..inner
    };

    // Stale content is dimmed so it is never mistaken for a live screen.
    render_screen(pane.parser.screen(), area, frame.buffer_mut(), !online && !ended);

    let screen = pane.parser.screen();
    if focused && ui.mode == Mode::Normal && online && pane.is_live() && !screen.hide_cursor() && scrolled == 0 {
        let (row, col) = screen.cursor_position();
        if row < area.height && col < area.width {
            frame.set_cursor_position((area.x + col, area.y + row));
        }
    }
}

fn color(c: vt100::Color) -> Color {
    match c {
        vt100::Color::Default => Color::Reset,
        vt100::Color::Idx(i) => Color::Indexed(i),
        vt100::Color::Rgb(r, g, b) => Color::Rgb(r, g, b),
    }
}

/// Copy a terminal screen into the frame buffer, cell for cell.
fn render_screen(screen: &vt100::Screen, area: Rect, buf: &mut Buffer, stale: bool) {
    for row in 0..area.height {
        for col in 0..area.width {
            let Some(cell) = screen.cell(row, col) else { continue };
            let Some(target) = buf.cell_mut((area.x + col, area.y + row)) else {
                continue;
            };
            // The second half of a wide character is drawn by the first.
            if cell.is_wide_continuation() {
                target.set_symbol("");
                continue;
            }
            let mut style = Style::new().fg(color(cell.fgcolor())).bg(color(cell.bgcolor()));
            for (on, modifier) in [
                (cell.bold(), Modifier::BOLD),
                (cell.dim() || stale, Modifier::DIM),
                (cell.italic(), Modifier::ITALIC),
                (cell.underline(), Modifier::UNDERLINED),
                (cell.inverse(), Modifier::REVERSED),
            ] {
                if on {
                    style = style.add_modifier(modifier);
                }
            }
            target.set_symbol(if cell.has_contents() { cell.contents() } else { " " });
            target.set_style(style);
        }
    }
}

fn draw_status(frame: &mut Frame, area: Rect, swarm: &Swarm, ui: &Ui) {
    let warn = Style::new().fg(Color::Black).bg(Color::Yellow);
    let (text, style) = match (&ui.mode, &ui.flash, swarm.notice()) {
        (Mode::ConfirmKill, _, _) => (
            " Kill this session? y to confirm, any other key cancels ".to_owned(),
            warn,
        ),
        (Mode::Prefix, _, _) => (
            format!(" {PREFIX_HINT} "),
            Style::new().add_modifier(Modifier::REVERSED),
        ),
        (_, Some(flash), _) => (format!(" {flash} "), warn),
        (_, None, Some(notice)) => (format!(" {notice} "), warn),
        // Never let this go unnoticed: every key is going to several agents.
        _ if swarm.broadcasting() => (
            format!(
                " BROADCAST: keys go to {} sessions · Ctrl+a b to stop ",
                swarm.broadcast_targets().len()
            ),
            Style::new()
                .fg(Color::White)
                .bg(Color::Red)
                .add_modifier(Modifier::BOLD),
        ),
        _ => (
            " Ctrl+a ? for help ".to_owned(),
            Style::new().add_modifier(Modifier::DIM),
        ),
    };
    frame.render_widget(Paragraph::new(text).style(style), area);
}

fn popup(frame: &mut Frame, width: u16, height: u16) -> Rect {
    let area = frame.area();
    let rect = Rect {
        x: area.width.saturating_sub(width) / 2,
        y: area.height.saturating_sub(height) / 2,
        width: width.min(area.width),
        height: height.min(area.height),
    };
    frame.render_widget(Clear, rect);
    rect
}

fn draw_picker(frame: &mut Frame, picker: &Picker, swarm: &Swarm) {
    let (title, items): (&str, Vec<String>) = match picker.node {
        None => (
            " Start a session on ",
            swarm
                .nodes()
                .iter()
                .map(|n| format!("{}{}", n.name, if n.online { "" } else { "  (offline)" }))
                .collect(),
        ),
        Some(_) => (" Profile ", swarm.profiles().map(str::to_owned).collect()),
    };
    let lines: Vec<Line> = items
        .iter()
        .enumerate()
        .map(|(i, item)| {
            let style = if i == picker.selected {
                Style::new().add_modifier(Modifier::REVERSED)
            } else {
                Style::new()
            };
            Line::styled(format!(" {} {item} ", i + 1), style)
        })
        .collect();
    let rect = popup(frame, 40, items.len() as u16 + 2);
    let block = Block::bordered()
        .title(title)
        .title_bottom(" Enter choose · Esc cancel ");
    frame.render_widget(Paragraph::new(lines).block(block), rect);
}

fn draw_help(frame: &mut Frame) {
    let lines = [
        "Keys go to the focused session, except after Ctrl+a:",
        "",
        "  c          start a session",
        "  n          jump to the next agent waiting for you",
        "  j / k      next / previous session",
        "  1-9        jump to a session",
        "  PgUp/PgDn  scroll back / forward",
        "  s          one, two or four sessions on screen",
        "  m          mark the session as a broadcast target",
        "  b          broadcast: type to all marked sessions,",
        "             or to every session if none is marked",
        "  x          kill the session",
        "  r          respawn an ended session",
        "  d          dismiss an ended session",
        "  Ctrl+a     send a literal Ctrl+a",
        "  q          quit; sessions keep running",
        "",
        "While a node is offline its sessions are dimmed",
        "and take no input.",
    ];
    let rect = popup(frame, 54, lines.len() as u16 + 2);
    let block = Block::bordered().title(" Help ").title_bottom(" any key closes ");
    frame.render_widget(Paragraph::new(lines.map(Line::from).to_vec()).block(block), rect);
}

/// Run the interface until the user quits. Sessions are left running.
pub async fn run(mut swarm: Swarm, mut node_events: mpsc::Receiver<(usize, NodeEvent)>) -> std::io::Result<()> {
    // `init` also installs a panic hook that restores the terminal.
    let mut terminal = ratatui::init();
    let _ = execute!(stdout(), EnableBracketedPaste);
    let result = event_loop(&mut terminal, &mut swarm, &mut node_events).await;
    let _ = execute!(stdout(), DisableBracketedPaste);
    ratatui::restore();
    swarm.shutdown();
    result
}

async fn event_loop(
    terminal: &mut DefaultTerminal,
    swarm: &mut Swarm,
    node_events: &mut mpsc::Receiver<(usize, NodeEvent)>,
) -> std::io::Result<()> {
    let mut ui = Ui::restore(swarm);
    let mut input = EventStream::new();
    loop {
        let size = terminal.size()?;
        let (rows, cols) = areas(Rect::new(0, 0, size.width, size.height), ui.split).screen;
        swarm.resize(rows, cols);
        terminal.draw(|frame| draw(frame, swarm, &ui))?;

        tokio::select! {
            event = input.next() => match event {
                Some(Ok(Event::Key(key))) => {
                    if ui.on_key(key, swarm) == Action::Quit {
                        return Ok(());
                    }
                }
                Some(Ok(Event::Paste(text))) => ui.on_paste(&text, swarm),
                Some(Ok(_)) => {}
                Some(Err(e)) => return Err(e),
                None => return Ok(()),
            },
            event = node_events.recv() => {
                let Some((node, event)) = event else { return Ok(()) };
                swarm.handle(node, event);
                // Apply a burst of output before redrawing once.
                for _ in 0..512 {
                    match node_events.try_recv() {
                        Ok((node, event)) => swarm.handle(node, event),
                        Err(_) => break,
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use ratatui::{backend::TestBackend, Terminal};
    use swarmux_proto::{ClientMsg, SessionId};

    use super::*;
    use crate::swarm::testing::*;

    fn key(code: KeyCode) -> KeyEvent {
        KeyEvent::new(code, KeyModifiers::NONE)
    }

    fn ctrl_a() -> KeyEvent {
        KeyEvent::new(KeyCode::Char('a'), KeyModifiers::CONTROL)
    }

    fn render(swarm: &Swarm, ui: &Ui) -> String {
        let mut terminal = Terminal::new(TestBackend::new(100, 20)).unwrap();
        terminal.draw(|f| draw(f, swarm, ui)).unwrap();
        let buf = terminal.backend().buffer().clone();
        (0..buf.area.height)
            .map(|y| (0..buf.area.width).map(|x| buf[(x, y)].symbol()).collect::<String>())
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Two nodes, one live session on each, with some output.
    fn two_nodes(dir: &std::path::Path, extra: &str) -> (Swarm, Vec<Wire>) {
        let (mut swarm, wires) = swarm_at(dir, &config(extra));
        connect(&mut swarm, &wires[0], 0, vec![info(1, SessionStatus::Live)]);
        connect(&mut swarm, &wires[1], 1, vec![info(2, SessionStatus::Live)]);
        output(&mut swarm, 0, 1, 1, "hello from a");
        output(&mut swarm, 1, 2, 1, "hello from b");
        for w in &wires {
            w.take();
        }
        (swarm, wires)
    }

    #[test]
    fn shows_nodes_sessions_and_the_focused_screen() {
        let dir = tempfile::tempdir().unwrap();
        let (mut swarm, _wires) = two_nodes(dir.path(), "");
        let ui = Ui::default();
        let screen = render(&swarm, &ui);
        assert!(screen.contains("● a"), "{screen}");
        assert!(screen.contains("● b"), "{screen}");
        assert!(
            screen.contains("1 s1 RUNNING") && screen.contains("2 s2 RUNNING"),
            "{screen}"
        );
        assert!(screen.contains("s1 @ a · shell · RUNNING"), "{screen}");
        assert!(
            screen.contains("hello from a") && !screen.contains("hello from b"),
            "{screen}"
        );
        assert!(!screen.contains("OFFLINE"), "{screen}");

        swarm.focus_next();
        let screen = render(&swarm, &ui);
        assert!(
            screen.contains("hello from b") && !screen.contains("hello from a"),
            "{screen}"
        );
    }

    #[test]
    fn offline_node_is_badged_and_its_pane_takes_no_input() {
        let dir = tempfile::tempdir().unwrap();
        let (mut swarm, wires) = two_nodes(dir.path(), "");
        let mut ui = Ui::default();
        disconnect(&mut swarm, 0);

        let screen = render(&swarm, &ui);
        assert!(screen.contains(OFFLINE_BADGE.trim()), "{screen}");
        assert!(screen.contains("○ a OFFLINE"), "{screen}");
        assert!(screen.contains("● b"), "the other node is unaffected: {screen}");
        assert!(
            screen.contains("hello from a"),
            "the last known screen stays visible: {screen}"
        );

        assert!(
            screen.contains("1 s1 OFFLINE"),
            "an unreachable session is not shown as running: {screen}"
        );

        ui.on_key(key(KeyCode::Char('y')), &mut swarm);
        ui.on_key(key(KeyCode::Enter), &mut swarm);
        assert!(wires[0].take().is_empty(), "keys must not reach an offline node");
        assert!(render(&swarm, &ui).contains("input is frozen"));

        // The pane on the healthy node still works.
        ui.on_key(ctrl_a(), &mut swarm);
        ui.on_key(key(KeyCode::Char('j')), &mut swarm);
        assert!(!render(&swarm, &ui).contains(OFFLINE_BADGE.trim()));
        ui.on_key(key(KeyCode::Char('y')), &mut swarm);
        assert!(matches!(wires[1].take().as_slice(), [ClientMsg::Stdin { data, .. }] if data == b"y"));

        // Back online: the badge goes away.
        connect(&mut swarm, &wires[0], 0, vec![info(1, SessionStatus::Live)]);
        swarm.focus_index(0);
        assert!(!render(&swarm, &ui).contains("OFFLINE"));
    }

    #[test]
    fn queued_input_is_shown_while_offline() {
        let dir = tempfile::tempdir().unwrap();
        let (mut swarm, _wires) = two_nodes(dir.path(), "offline_input='queue'");
        let mut ui = Ui::default();
        disconnect(&mut swarm, 0);
        ui.on_key(key(KeyCode::Char('y')), &mut swarm);
        let screen = render(&swarm, &ui);
        assert!(screen.contains("1 bytes of input queued"), "{screen}");
        assert!(screen.contains(OFFLINE_BADGE.trim()), "{screen}");
    }

    #[test]
    fn keys_reach_the_session_and_prefix_commands_do_not() {
        let dir = tempfile::tempdir().unwrap();
        let (mut swarm, wires) = two_nodes(dir.path(), "");
        let mut ui = Ui::default();

        ui.on_key(key(KeyCode::Char('l')), &mut swarm);
        ui.on_key(key(KeyCode::Up), &mut swarm);
        ui.on_key(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL), &mut swarm);
        let sent: Vec<Vec<u8>> = wires[0]
            .take()
            .into_iter()
            .map(|m| {
                if let ClientMsg::Stdin { data, .. } = m {
                    data
                } else {
                    panic!("{m:?}")
                }
            })
            .collect();
        assert_eq!(sent, [b"l".to_vec(), b"\x1b[A".to_vec(), vec![0x03]]);

        ui.on_key(ctrl_a(), &mut swarm);
        assert_eq!(ui.mode, Mode::Prefix);
        assert!(render(&swarm, &ui).contains("x kill"));
        ui.on_key(key(KeyCode::Char('2')), &mut swarm);
        assert_eq!((swarm.focus(), &ui.mode), (1, &Mode::Normal));
        assert!(wires[0].take().is_empty() && wires[1].take().is_empty());

        ui.on_key(ctrl_a(), &mut swarm);
        ui.on_key(ctrl_a(), &mut swarm);
        assert!(matches!(wires[1].take().as_slice(), [ClientMsg::Stdin { data, .. }] if data == &[0x01]));
    }

    #[test]
    fn kill_needs_confirmation() {
        let dir = tempfile::tempdir().unwrap();
        let (mut swarm, wires) = two_nodes(dir.path(), "");
        let mut ui = Ui::default();

        ui.on_key(ctrl_a(), &mut swarm);
        ui.on_key(key(KeyCode::Char('x')), &mut swarm);
        assert!(render(&swarm, &ui).contains("Kill this session?"));
        ui.on_key(key(KeyCode::Char('n')), &mut swarm);
        assert!(wires[0].take().is_empty(), "anything but y cancels");

        ui.on_key(ctrl_a(), &mut swarm);
        ui.on_key(key(KeyCode::Char('x')), &mut swarm);
        ui.on_key(key(KeyCode::Char('y')), &mut swarm);
        assert!(matches!(
            wires[0].take().as_slice(),
            [ClientMsg::Kill {
                session: SessionId(1),
                ..
            }]
        ));
    }

    #[test]
    fn picker_chooses_a_node_then_launches() {
        let dir = tempfile::tempdir().unwrap();
        let (mut swarm, wires) = two_nodes(dir.path(), "");
        let mut ui = Ui::default();

        ui.on_key(ctrl_a(), &mut swarm);
        ui.on_key(key(KeyCode::Char('c')), &mut swarm);
        let screen = render(&swarm, &ui);
        assert!(
            screen.contains("Start a session on") && screen.contains("2 b"),
            "{screen}"
        );
        ui.on_key(key(KeyCode::Down), &mut swarm);
        ui.on_key(key(KeyCode::Enter), &mut swarm);

        // Only one profile is configured, so there is no second question.
        assert_eq!(ui.mode, Mode::Normal);
        assert!(wires[0].take().is_empty());
        assert!(matches!(wires[1].take().as_slice(), [ClientMsg::Spawn { spec, .. }] if spec.profile == "shell"));
    }

    #[test]
    fn ended_sessions_offer_respawn_instead_of_an_offline_badge() {
        let dir = tempfile::tempdir().unwrap();
        let (mut swarm, wires) = swarm_at(dir.path(), &config(""));
        connect(
            &mut swarm,
            &wires[0],
            0,
            vec![info(1, SessionStatus::TerminatedHostReboot)],
        );
        let screen = render(&swarm, &Ui::default());
        assert!(screen.contains("TERMINATED_HOST_REBOOT"), "{screen}");
        assert!(screen.contains("1 s1 REBOOTED"), "{screen}");
        assert!(screen.contains("Ctrl+a r respawn"), "{screen}");

        let mut ui = Ui::default();
        ui.on_key(ctrl_a(), &mut swarm);
        ui.on_key(key(KeyCode::Char('r')), &mut swarm);
        assert!(
            matches!(wires[0].take().last(), Some(ClientMsg::Spawn { .. })),
            "one keystroke after the prefix respawns"
        );
    }

    #[test]
    fn narrow_terminals_drop_the_sidebar_and_nothing_panics_when_tiny() {
        assert!(areas(Rect::new(0, 0, 60, 20), Split::Single).sidebar.is_none());
        let wide = areas(Rect::new(0, 0, 120, 40), Split::Single);
        assert_eq!(wide.screen, (40 - 1 - 2, 120 - SIDEBAR_WIDTH - 2));

        let dir = tempfile::tempdir().unwrap();
        let (swarm, _wires) = two_nodes(dir.path(), "");
        for (w, h) in [(1, 1), (5, 2), (30, 3), (200, 60)] {
            let mut terminal = Terminal::new(TestBackend::new(w, h)).unwrap();
            for split in Split::ALL {
                let ui = Ui {
                    mode: Mode::Help,
                    split,
                    flash: None,
                };
                terminal.draw(|f| draw(f, &swarm, &ui)).unwrap();
            }
        }
    }

    #[test]
    fn approval_hotkey_jumps_to_the_waiting_agent_on_another_node() {
        let dir = tempfile::tempdir().unwrap();
        let (mut swarm, wires) = two_nodes(dir.path(), "");
        let mut ui = Ui::default();
        assert!(!render(&swarm, &ui).contains("waiting"));

        let waiting = swarmux_proto::NodeMsg::StateChanged {
            session: SessionId(2),
            state: AgentState::Waiting,
        };
        swarm.handle(1, NodeEvent::Message(waiting));
        let screen = render(&swarm, &ui);
        assert!(screen.contains("1 waiting · Ctrl+a n"), "{screen}");
        assert!(screen.contains("2 s2 WAITING"), "{screen}");
        assert!(screen.contains("hello from a"), "focus has not moved yet: {screen}");

        ui.on_key(ctrl_a(), &mut swarm);
        ui.on_key(key(KeyCode::Char('n')), &mut swarm);
        assert_eq!(swarm.focus(), 1);
        let screen = render(&swarm, &ui);
        assert!(
            screen.contains("s2 @ b · shell · WAITING") && screen.contains("hello from b"),
            "{screen}"
        );

        // Answer it; the keystroke goes to that agent.
        ui.on_key(key(KeyCode::Char('y')), &mut swarm);
        assert!(
            matches!(wires[1].take().as_slice(), [ClientMsg::Stdin { session: SessionId(2), data }] if data == b"y")
        );

        // Nothing else waiting: say so and stay put.
        let running = swarmux_proto::NodeMsg::StateChanged {
            session: SessionId(2),
            state: AgentState::Running,
        };
        swarm.handle(1, NodeEvent::Message(running));
        ui.on_key(ctrl_a(), &mut swarm);
        ui.on_key(key(KeyCode::Char('n')), &mut swarm);
        assert_eq!(swarm.focus(), 1);
        assert!(render(&swarm, &ui).contains("no agent is waiting"));
    }

    #[test]
    fn split_layouts_show_several_sessions_at_one_shared_size() {
        // Odd sizes on purpose: tiles may differ by a cell, sessions may not.
        for split in Split::ALL {
            let a = areas(Rect::new(0, 0, 131, 42), split);
            assert_eq!(a.tiles.len(), split.tiles());
            for tile in &a.tiles {
                let inner = Block::bordered().inner(*tile);
                assert!(inner.height >= a.screen.0 && inner.width >= a.screen.1, "{split:?}");
                assert!(
                    inner.height - a.screen.0 <= 1 && inner.width - a.screen.1 <= 1,
                    "{split:?}"
                );
            }
        }
        assert_eq!(Split::Grid.visible(5), 4..8);
        assert_eq!(Split::Columns.visible(5), 4..6);
        assert_eq!(Split::Single.visible(5), 5..6);

        let dir = tempfile::tempdir().unwrap();
        let (mut swarm, wires) = two_nodes(dir.path(), "");
        let mut ui = Ui::restore(&swarm);
        assert_eq!(ui.split, Split::Single);
        ui.on_key(ctrl_a(), &mut swarm);
        ui.on_key(key(KeyCode::Char('s')), &mut swarm);
        assert_eq!(ui.split, Split::Columns);
        let screen = render(&swarm, &ui);
        assert!(
            screen.contains("hello from a") && screen.contains("hello from b"),
            "both sessions are visible: {screen}"
        );
        assert!(screen.contains("1 s1 @ a") && screen.contains("2 s2 @ b"), "{screen}");

        // Keys still go to the focused session only.
        ui.on_key(key(KeyCode::Char('z')), &mut swarm);
        assert_eq!(wires[0].take().len(), 1);
        assert!(wires[1].take().is_empty());

        assert_eq!(Ui::restore(&swarm).split, Split::Columns, "the layout is remembered");
    }

    #[test]
    fn broadcast_is_announced_and_types_into_every_marked_session() {
        let dir = tempfile::tempdir().unwrap();
        let (mut swarm, wires) = two_nodes(dir.path(), "");
        let mut ui = Ui::default();
        for keys in ['m', 'j', 'm', 'b'] {
            ui.on_key(ctrl_a(), &mut swarm);
            ui.on_key(key(KeyCode::Char(keys)), &mut swarm);
        }
        let screen = render(&swarm, &ui);
        assert!(screen.contains("BROADCAST: keys go to 2 sessions"), "{screen}");
        assert!(screen.contains("* 1 s1") && screen.contains("* 2 s2"), "{screen}");

        ui.on_key(key(KeyCode::Char('y')), &mut swarm);
        assert_eq!((wires[0].take().len(), wires[1].take().len()), (1, 1));

        ui.on_key(ctrl_a(), &mut swarm);
        ui.on_key(key(KeyCode::Char('b')), &mut swarm);
        assert!(!render(&swarm, &ui).contains("BROADCAST"));
        ui.on_key(key(KeyCode::Char('y')), &mut swarm);
        assert_eq!((wires[0].take().len(), wires[1].take().len()), (0, 1));
    }
}
