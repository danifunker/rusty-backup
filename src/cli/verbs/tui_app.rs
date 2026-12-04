//! `rb-cli tui` — a full-screen terminal UI (milestone M1: the tab shell).
//!
//! This mirrors the desktop GUI: a top tab bar (Backup / Restore / Inspect /
//! New Disk / Optical / Archives / Commander / Convert / Settings) over the same
//! shared `src/model/` runner layer the GUI uses. Real tabs so far: **Inspect**
//! (a selectable disk list; a disk, image, backup or remote image opens on the
//! shared Inspect controller with its grid and disk tools, see
//! `tui_app/inspect.rs`, each partition opening a filesystem **Explorer**, one
//! browser pane over the partition: see `tui_app/explorer.rs`); **New Disk** (two shortcuts
//! into the Build Disk tab: a bootable preset or a CD-ROM); and **Settings** (an
//! interactive `UpdateConfig` editor). The progress overlay (live rate + ETA via
//! `RateTracker`) is wired as a preview. Later milestones fill the remaining
//! tabs (Backup / Restore / Optical / Archives / Commander / Convert). See
//! `docs/tui_plan.md`.
//!
//! Conventions (Midnight Commander / CUA + k9s / lazygit): Left/Right change
//! tabs, Up/Down move the selection within a tab, Enter drills in, Esc backs
//! out; a persistent context-sensitive footer key bar, a `?` help overlay,
//! selection via reversed video, a privilege badge, and a bottom progress bar.
//!
//! Portability: pure Rust (ratatui + crossterm, no C libraries, no OS-version
//! floor beyond the toolchain's). Borders adapt to the terminal — rounded
//! Unicode box-drawing on capable UTF-8 terminals, an ASCII fallback (`+ - |`)
//! on serial / MiSTer / old vt (see [`choose_border_set`]; `RB_TUI_ASCII=1`
//! forces the fallback). `$NO_COLOR` is honored, and it degrades gracefully
//! below a minimum terminal size instead of crashing.

use anyhow::Result;
use crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use ratatui::layout::{Alignment, Constraint, Direction, Flex, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::symbols::border;

// `symbols::border::Set` gained a lifetime parameter in ratatui 0.30
// (`Set<'a>`); the vintage macOS 10.7 build pins ratatui 0.29, where it's a
// plain `Set`. This alias lets the same source compile against both — the
// `ratatui-legacy` feature is enabled only by the vintage manifest's `tui`.
#[cfg(feature = "ratatui-legacy")]
type BorderSet = border::Set;
#[cfg(not(feature = "ratatui-legacy"))]
type BorderSet = border::Set<'static>;
use ratatui::text::{Line, Span, Text};
use ratatui::widgets::{Block, Borders, Clear, List, ListItem, ListState, Paragraph, Tabs, Wrap};
use ratatui::{DefaultTerminal, Frame};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::controller::app::{format_size, RateTracker};
use crate::controller::app::{DiskDevice, RecentMode};

mod archives;
mod ask;
mod backup;
mod build_disk;
mod commander;
mod convert;
mod dialogs;
mod draw;
mod explorer;
mod hints;
mod inspect;
#[cfg(feature = "optical")]
mod optical;
mod picker;
mod resize;
mod resize_image;
mod restore;
mod settings;
mod shell;
mod table_edit;
mod terminal;
mod writer;

use hints::*;
use picker::*;
use terminal::*;

use archives::ArchiveState;
use backup::BackupState;
use build_disk::BuildDiskState;
use convert::ConvertState;
use inspect::InspectState;
#[cfg(feature = "optical")]
use optical::OpticalState;
use restore::RestoreState;
use settings::SettingsState;

/// A key in a scrolling text window (CHD Info): moves `scroll`, or `true` when it closes the window.
pub(super) fn text_window_key(code: KeyCode, scroll: &mut usize) -> bool {
    match code {
        KeyCode::Esc | KeyCode::Enter => {
            *scroll = 0;
            return true;
        }
        KeyCode::Up | KeyCode::Char('k') => *scroll = scroll.saturating_sub(1),
        KeyCode::Down | KeyCode::Char('j') => *scroll += 1,
        KeyCode::PageUp => *scroll = scroll.saturating_sub(10),
        KeyCode::PageDown => *scroll += 10,
        _ => {}
    }
    false
}

/// Which CHD option a Backup or Optical row edits.
#[cfg(feature = "chd")]
#[derive(Clone, Copy)]
pub(super) enum ChdRow {
    Mode,
    Hunk,
    Codec(usize),
}

/// A CHD option row's label and value, for Backup (hard disk) and Optical (CD) alike (LOP-018).
#[cfg(feature = "chd")]
pub(super) fn chd_option_row(
    chd: &crate::controller::app::chd::ChdOptionsControl,
    profile: crate::controller::app::chd::ChdProfile,
    row: ChdRow,
) -> (&'static str, String) {
    use crate::controller::app::chd::{codec_label, unit_size_for};
    match row {
        ChdRow::Mode => ("CHD:", format!("< {} >", chd.mode.label())),
        ChdRow::Hunk => {
            let h = chd.custom.hunk_size;
            let unit = unit_size_for(profile);
            let err = chd
                .validate(profile)
                .err()
                .map(|e| format!("  {e}"))
                .unwrap_or_default();
            ("  Hunk:", format!("< {h} >  (unit {unit} bytes){err}"))
        }
        ChdRow::Codec(slot) => {
            let label = ["  Codec 1:", "  Codec 2:", "  Codec 3:", "  Codec 4:"][slot.min(3)];
            (
                label,
                format!("< {} >", codec_label(chd.custom.codecs[slot])),
            )
        }
    }
}

/// `rows[at]` moved `delta` rows on, wrapping round the list (LOP-018: one copy for every screen).
pub(super) fn wrap_at<T: Copy>(rows: &[T], at: usize, delta: isize) -> T {
    let n = rows.len() as isize;
    rows[((at as isize + delta).rem_euclid(n)) as usize]
}

/// The row `delta` steps from `cur`, wrapping; from the first row when `cur` is not listed.
pub(super) fn step_in<T: Copy + PartialEq>(rows: &[T], cur: T, delta: isize) -> T {
    wrap_at(
        rows,
        rows.iter().position(|r| *r == cur).unwrap_or(0),
        delta,
    )
}

/// The value after (or before) `cur` in `list`, wrapping; an empty list keeps `cur` (LTU-018).
pub(super) fn cycle<T: Copy + PartialEq>(list: &[T], cur: T, forward: bool) -> T {
    let n = list.len();
    match list.iter().position(|x| *x == cur) {
        Some(i) if forward => list[(i + 1) % n],
        Some(i) => list[(i + n - 1) % n],
        None => list.first().copied().unwrap_or(cur),
    }
}

/// A progress bar's numbers: each screen's tick copies its controller's byte counts in.
#[derive(Default)]
struct ProgressShared {
    current: u64,
    total: u64,
    done: bool,
}

/// A running progress task the UI is showing. The `RateTracker` lives on the UI
/// side and is fed the shared byte count each tick - the same speed/ETA
/// estimator the GUI and CLI use.
struct Progress {
    shared: Arc<Mutex<ProgressShared>>,
    tracker: RateTracker,
    label: String,
    /// The screen whose job this bar shows; only Esc there cancels it (LTU-005).
    tab: TabId,
}

/// One row of a disk's partition table read without elevation (the Inspect screen's fallback).
struct PartRow {
    label: String,
    fs_hint: String,
    size: u64,
}

/// Terminals refuse OSC 52 payloads past roughly 100 KB, so longer text is only shown.
const OSC52_MAX: usize = 74 * 1024;

/// Ask the terminal to put `text` on the clipboard (OSC 52); best effort, `false` when too long.
fn osc52_copy(text: &str) -> bool {
    if text.len() > OSC52_MAX {
        return false;
    }
    let seq = format!("\x1b]52;c;{}\x07", base64(text.as_bytes()));
    // Tests run without a terminal; the sequence is only written to a real one.
    if !cfg!(test) {
        use std::io::Write as _;
        let mut out = std::io::stdout();
        let _ = out.write_all(seq.as_bytes());
        let _ = out.flush();
    }
    true
}

/// Standard base64 with padding, for the OSC 52 payload.
fn base64(bytes: &[u8]) -> String {
    const ABC: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for (i, shift) in [18u32, 12, 6, 0].iter().enumerate() {
            if i <= chunk.len() {
                out.push(ABC[((n >> shift) & 63) as usize] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// Render raw bytes for the View overlay: as text lines, or a hex dump when the
/// content looks binary.
fn bytes_to_lines(bytes: &[u8]) -> Vec<String> {
    if bytes.is_empty() {
        return vec!["(empty)".to_string()];
    }
    let mut lines = Vec::new();
    if looks_textual(bytes) {
        for line in String::from_utf8_lossy(bytes).lines().take(5000) {
            lines.push(line.replace('\t', "    "));
        }
    } else {
        for (i, chunk) in bytes.chunks(16).take(4096).enumerate() {
            let hex: String = chunk.iter().map(|b| format!("{b:02x} ")).collect();
            let ascii: String = chunk
                .iter()
                .map(|&b| {
                    if (0x20..0x7f).contains(&b) {
                        b as char
                    } else {
                        '.'
                    }
                })
                .collect();
            lines.push(format!("{:08x}  {hex:<48} {ascii}", i * 16));
        }
    }
    lines
}

/// Top-level tabs, mirroring the desktop GUI (the first five) plus Commander,
/// Convert, and Settings promoted to their own tabs.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TabId {
    Backup,
    Restore,
    Build,
    Inspect,
    NewDisk,
    Optical,
    Archives,
    Commander,
    Convert,
    Settings,
}

const TABS: &[(TabId, &str)] = &[
    (TabId::Backup, "Backup"),
    (TabId::Restore, "Restore"),
    (TabId::Inspect, "Inspect"),
    (TabId::Convert, "Convert"),
    (TabId::Build, "Build Disk"),
    (TabId::NewDisk, "New Disk"),
    (TabId::Optical, "Optical"),
    (TabId::Archives, "Archives"),
    (TabId::Commander, "Commander"),
    (TabId::Settings, "Settings"),
];

/// Inspect is the GUI's default tab; open on it too.
const DEFAULT_TAB: usize = 2;

/// Entry point for the `tui` verb. Guards the terminal, runs the event loop,
/// and always restores the terminal (ratatui installs a panic hook that does
/// the same on an unwind).
pub fn run() -> Result<()> {
    run_on(DEFAULT_TAB, "rb-cli tui")
}

/// Launch the TUI opened on a specific tab. `menu` uses this to absorb the old
/// appliance verb: `rb-cli menu` opens the full TUI on the Backup tab (the
/// appliance's backup/restore focus) instead of running a separate screen.
/// `label` names the entry verb for the interactive-TTY guard message.
pub fn run_on(initial_tab: usize, label: &'static str) -> Result<()> {
    crate::cli::tui::require_interactive_tty(
        label,
        "run it directly in a terminal, not from a pipe or CI",
    )?;

    let mut terminal = ratatui::init();
    // An old Terminal.app may not give a blank alternate screen, and ratatui only redraws changed cells.
    let _ = terminal.clear();
    let mut app = App::new_on(initial_tab);
    app.start_update_check();
    let outcome = app.run(&mut terminal);
    ratatui::restore();
    outcome
}

/// Tab index of the Backup screen (used by the `menu` alias entry).
pub const BACKUP_TAB: usize = 0;

/// The New Disk tab's two entries. Each opens Build Disk on that kind, whose controller builds
/// the disk through the model, so the tab holds no wizard of its own (LTU-012).
const NEW_CLASSES: &[(&str, crate::controller::build_disk::DiskKind, &str)] = &[
    (
        "Bootable hard disk",
        crate::controller::build_disk::DiskKind::Preset,
        "A ready-to-boot preset: Sharp X68000 (Human68k), SGI IRIX (EFS), and the easy targets.",
    ),
    (
        "CD-ROM",
        crate::controller::build_disk::DiskKind::Cd,
        "A disc image (.iso) for SGI, Mac or NeXT, blank or filled from a host folder.",
    ),
];

/// What a finished [`TuiTask`] does to the app, run on the UI thread.
type TaskDone = Box<dyn FnOnce(&mut App) + Send>;

/// A slow TUI operation off the UI thread; the screen keeps drawing and the result lands in `tick`.
type TuiTask = crate::controller::task::ShellTask<TaskDone>;

struct App {
    palette: Palette,
    border: BorderSet,
    /// Whether we're running with elevated privileges (root / admin). Device
    /// operations (raw backup / restore / write) require it.
    elevated: bool,
    active: usize,
    scroll: u16,
    /// Cursor index into the active tab's selectable rows (Inspect disk list).
    selection: usize,
    /// The Inspect screen: the open source, its grid and tools (lazily created on first visit).
    inspect: Option<InspectState>,
    /// The shared "Open file / backup" picker (path + recent + Tab-browse).
    open_picker: Option<FilePicker>,
    /// The per-partition filesystem Explorer overlay, when open.
    explorer: Option<commander::CommanderView>,
    /// Transient status/error line shown on the Inspect screen.
    status: Option<String>,
    /// A running progress task (the preview / future backup-restore-convert).
    progress: Option<Progress>,
    /// The app shell's rules: the device list (`shell.devices()`) and its refresh job.
    shell: crate::controller::app::AppController,
    /// The device list is listed when the Inspect or Backup tab is first shown.
    devices_loaded: bool,
    /// `r` started a device refresh whose end the status line reports.
    refreshing_devices: bool,
    /// The New Disk tab's highlighted entry.
    newdisk_sel: usize,
    /// The Backup screen state (lazily created on first visit).
    backup: Option<BackupState>,
    /// The Restore screen state (lazily created on first visit).
    restore: Option<RestoreState>,
    /// The Build Disk screen state (lazily created on first visit).
    build_disk: Option<BuildDiskState>,
    /// The Convert screen state (lazily created on first visit).
    convert: Option<ConvertState>,
    /// The Optical screen state (lazily created on first visit).
    #[cfg(feature = "optical")]
    optical: Option<OpticalState>,
    /// The Archives screen state (lazily created on first visit).
    archive: Option<ArchiveState>,
    /// The Commander dual-pane state (lazily created on first visit).
    commander: Option<commander::CommanderView>,
    /// The tab Commander's Close returns to; `None` when the TUI started on Commander.
    tab_before_commander: Option<usize>,
    /// The Settings tab state (lazily loaded on first visit).
    settings: Option<SettingsState>,
    /// The `:` command-palette input line being typed, if open.
    palette_input: Option<String>,
    /// A command-palette line ready to run (the run loop suspends the TUI,
    /// executes it, and re-enters).
    pending_palette: Option<String>,
    show_help: bool,
    /// First visible row of the `?` window. The list is per-screen and the
    /// Explorer's is longer than a short terminal, so it scrolls rather than
    /// silently stopping at the bottom edge.
    help_scroll: usize,
    should_quit: bool,
    /// When Ctrl-C was last pressed, so a second press can force a quit mid-write.
    ctrl_c_at: Option<std::time::Instant>,
    /// A slow operation running as a job behind a "Working" box; keys wait until it ends.
    task: TuiTask,
}

impl App {
    fn new_on(initial_tab: usize) -> Self {
        let notify = Arc::new(crate::controller::task::NoNotify);
        Self::with_shell(
            initial_tab,
            crate::controller::app::AppController::new(notify),
        )
    }

    /// For tests: recent files and other config kept in memory.
    #[cfg(test)]
    fn headless_on(initial_tab: usize) -> Self {
        Self::with_shell(
            initial_tab,
            crate::controller::app::AppController::headless(),
        )
    }

    fn with_shell(initial_tab: usize, shell: crate::controller::app::AppController) -> Self {
        let active = initial_tab.min(TABS.len() - 1);
        let mut app = App {
            palette: Palette::detect(),
            border: choose_border_set(),
            elevated: crate::controller::app::running_elevated(),
            active,
            scroll: 0,
            selection: 0,
            inspect: None,
            open_picker: None,
            explorer: None,
            status: None,
            progress: None,
            shell,
            devices_loaded: false,
            refreshing_devices: false,
            newdisk_sel: 0,
            backup: None,
            restore: None,
            build_disk: None,
            convert: None,
            #[cfg(feature = "optical")]
            optical: None,
            archive: None,
            commander: None,
            tab_before_commander: None,
            settings: None,
            palette_input: None,
            pending_palette: None,
            show_help: false,
            help_scroll: 0,
            should_quit: false,
            ctrl_c_at: None,
            task: TuiTask::new(Arc::new(crate::controller::task::NoNotify)),
        };
        app.on_tab_changed();
        app
    }

    /// An Optical job runs whose end the screen shows.
    fn optical_busy(&self) -> bool {
        #[cfg(feature = "optical")]
        {
            self.optical.as_ref().is_some_and(|o| o.busy())
        }
        #[cfg(not(feature = "optical"))]
        {
            false
        }
    }

    /// Short privilege label for the status line.
    fn privilege_label(&self) -> &'static str {
        if !self.elevated {
            "user"
        } else if cfg!(windows) {
            "admin"
        } else {
            "root"
        }
    }

    /// A yellow caution line for tabs whose real operations touch a physical
    /// disk, shown only when we're not elevated (so those actions will be
    /// disabled once wired up). `None` when elevated.
    fn device_note(&self) -> Option<Line<'static>> {
        if self.elevated {
            None
        } else {
            Some(Line::styled(
                "Note: operations on a physical disk are disabled - re-run elevated \
                 (sudo / Run as administrator).",
                self.palette.warn(),
            ))
        }
    }

    fn run(mut self, terminal: &mut DefaultTerminal) -> Result<()> {
        while !self.should_quit {
            terminal.draw(|frame| self.draw(frame))?;
            if SCRIPTED_OPEN.swap(false, std::sync::atomic::Ordering::Relaxed) {
                self.on_key(crossterm::event::KeyEvent::from(SCRIPTED_PICK));
                continue;
            }
            self.handle_events()?;
            if let Some(cmd) = self.pending_palette.take() {
                self.run_palette(terminal, &cmd)?;
                if let Some(ex) = self.explorer.as_mut() {
                    ex.after_palette();
                }
            }
        }
        Ok(())
    }

    /// Suspend the alt-screen, run a `rb-cli` verb line to the real terminal,
    /// wait for a keypress, then re-enter the TUI. This is the command palette's
    /// escape hatch to any flat CLI verb.
    fn run_palette(&mut self, terminal: &mut DefaultTerminal, input: &str) -> Result<()> {
        use crossterm::terminal::{
            disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
        };
        let _ = disable_raw_mode();
        let _ = crossterm::execute!(std::io::stdout(), LeaveAlternateScreen);
        println!("$ rb-cli {input}\n");
        match run_palette_command(input) {
            Ok(()) => {}
            Err(e) => eprintln!("error: {e:#}"),
        }
        println!("\n[Press Enter to return to the TUI]");
        let mut line = String::new();
        let _ = std::io::stdin().read_line(&mut line);
        let _ = enable_raw_mode();
        let _ = crossterm::execute!(std::io::stdout(), EnterAlternateScreen);
        let _ = terminal.clear();
        Ok(())
    }

    fn current(&self) -> TabId {
        TABS[self.active].0
    }

    // --- input -----------------------------------------------------------

    fn handle_events(&mut self) -> Result<()> {
        // Advance progress every tick, even when no key arrives, so the bar and
        // its rate / ETA animate.
        self.tick();
        // Commander jobs finish without a keypress, so poll faster while one runs.
        let working = self.commander.as_ref().is_some_and(|c| c.is_working())
            || self.explorer.as_ref().is_some_and(|c| c.is_working())
            || self.inspect.as_ref().is_some_and(|s| s.busy())
            || self.optical_busy();
        let wait = if working { 50 } else { 200 };
        if !event::poll(Duration::from_millis(wait))? {
            return Ok(());
        }
        let Event::Key(key) = event::read()? else {
            return Ok(());
        };
        if key.kind != KeyEventKind::Press {
            return Ok(());
        }
        self.on_key(key);
        Ok(())
    }

    /// One key press, routed to whatever owns the keyboard.
    fn on_key(&mut self, key: crossterm::event::KeyEvent) {
        self.on_key_inner(key);
        self.leave_commander_if_closed();
    }

    fn on_key_inner(&mut self, key: crossterm::event::KeyEvent) {
        if key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL) {
            // A second Ctrl-C while a write runs is the way out of a hung job (LTU-001).
            let pressed = std::time::Instant::now();
            let again = self
                .ctrl_c_at
                .replace(pressed)
                .is_some_and(|at| pressed.duration_since(at).as_secs() < 3);
            if again {
                self.should_quit = true;
            } else if let Some(what) = self.running_write() {
                self.status = Some(format!(
                    "{what} is still running; quitting now leaves its target damaged. Press Ctrl-C again to quit anyway."
                ));
            } else {
                self.request_quit();
            }
            return;
        }
        // A running task owns the keyboard: Esc asks it to stop, everything else waits.
        if self.task.is_active() {
            if key.code == KeyCode::Esc {
                self.task.cancel();
            }
            return;
        }

        // The help overlay is modal. It scrolls: the Explorer's list is longer
        // than a short terminal can show, and a list that silently stops at the
        // bottom edge is the same discoverability bug this window exists to fix.
        if self.show_help {
            match key.code {
                KeyCode::Esc | KeyCode::Char('?') | KeyCode::Enter | KeyCode::F(1) => {
                    self.show_help = false;
                    self.help_scroll = 0;
                }
                KeyCode::Up | KeyCode::Char('k') => {
                    self.help_scroll = self.help_scroll.saturating_sub(1)
                }
                KeyCode::Down | KeyCode::Char('j') => self.help_scroll += 1,
                KeyCode::PageUp => self.help_scroll = self.help_scroll.saturating_sub(10),
                KeyCode::PageDown => self.help_scroll += 10,
                KeyCode::Home => self.help_scroll = 0,
                // Clamped against the real row count when drawn, so overshooting
                // here just parks at the bottom.
                KeyCode::End => self.help_scroll = usize::MAX / 2,
                _ => {}
            }
            return;
        }

        // The `:` command palette input is modal while open.
        if self.palette_input.is_some() {
            match key.code {
                KeyCode::Enter => {
                    let cmd = self.palette_input.take().unwrap_or_default();
                    if !cmd.trim().is_empty() {
                        self.pending_palette = Some(cmd);
                    }
                }
                KeyCode::Esc => self.palette_input = None,
                KeyCode::Backspace => {
                    if let Some(s) = self.palette_input.as_mut() {
                        s.pop();
                    }
                }
                KeyCode::Char(c) if !c.is_control() => {
                    if let Some(s) = self.palette_input.as_mut() {
                        s.push(c);
                    }
                }
                _ => {}
            }
            return;
        }

        // The shared Open picker (path + recent + Tab-browse).
        if self.open_picker.is_some() {
            match self.open_picker.as_mut().unwrap().handle_key(key.code) {
                Some(PickResult::Cancel) => self.open_picker = None,
                Some(PickResult::Confirm(path)) => {
                    self.open_picker = None;
                    self.open_target(path);
                }
                None => {}
            }
            return;
        }

        // F12 hides the update banner wherever the keyboard is.
        if key.code == KeyCode::F(12) && self.update_banner().is_some() {
            use crate::controller::Controller as _;
            self.shell
                .apply(crate::controller::app::AppAction::DismissUpdate);
            return;
        }

        // The filesystem Explorer is a modal window over the Inspect tab.
        if let Some(ex) = self.explorer.as_mut() {
            // F1 inside the editor shows the editor's keys; `?` there is just a character.
            if key.code == KeyCode::F(1) && ex.editor_open() {
                self.show_help = true;
                self.help_scroll = 0;
                return;
            }
            if !ex.handle_key(key) {
                match key.code {
                    KeyCode::Char(':') => self.palette_input = Some(String::new()),
                    KeyCode::Char('q') => self.request_quit(),
                    _ => {}
                }
            }
            self.after_explorer();
            return;
        }

        // The Inspect screen owns the keys of an open source and of its windows.
        if self.current() == TabId::Inspect && self.handle_inspect_key(key.code) {
            return;
        }

        // New Disk takes Up / Down / Enter; Left / Right still switch tabs.
        if self.current() == TabId::NewDisk && self.handle_newdisk_key(key.code) {
            return;
        }

        // The Backup screen owns most keys on its tab.
        if self.current() == TabId::Backup && self.handle_backup_key(key.code) {
            return;
        }

        // The Restore screen owns most keys on its tab.
        if self.current() == TabId::Restore && self.handle_restore_key(key.code) {
            return;
        }

        // The Build Disk screen owns most keys on its tab.
        if self.current() == TabId::Build && self.handle_build_disk_key(key.code) {
            return;
        }

        // The Convert screen owns most keys on its tab.
        if self.current() == TabId::Convert && self.handle_convert_key(key.code) {
            return;
        }

        // The Optical screen owns most keys on its tab.
        #[cfg(feature = "optical")]
        if self.current() == TabId::Optical && self.handle_optical_key(key.code) {
            return;
        }

        // The Archives screen owns most keys on its tab.
        if self.current() == TabId::Archives && self.handle_archive_key(key.code) {
            return;
        }

        // The Commander screen hands its keys to its controller; unbound ones fall through.
        if self.current() == TabId::Commander {
            if let Some(c) = self.commander.as_mut() {
                if c.handle_key(key) {
                    return;
                }
            }
        }

        // The Settings tab owns Up/Down/Enter (Left/Right still switch tabs).
        if self.current() == TabId::Settings && self.handle_settings_key(key.code) {
            return;
        }

        match key.code {
            KeyCode::Char('?') | KeyCode::F(1) => self.show_help = true,
            KeyCode::Char(':') => self.palette_input = Some(String::new()),
            KeyCode::Char('q') => self.request_quit(),
            KeyCode::Esc => self.on_back(),
            // Left / Right (and Tab, and vim h/l) change tabs ("windows").
            KeyCode::Tab | KeyCode::Right | KeyCode::Char('l') => self.switch_tab(1),
            KeyCode::BackTab | KeyCode::Left | KeyCode::Char('h') => self.switch_tab(-1),
            KeyCode::Char(c @ '1'..='9') => {
                let idx = (c as u8 - b'1') as usize;
                if idx < TABS.len() {
                    self.active = idx;
                    self.scroll = 0;
                    self.on_tab_changed();
                }
            }
            // Up / Down move the selection within the pane (or scroll it when
            // the pane has no selectable rows).
            KeyCode::Up | KeyCode::Char('k') => self.move_cursor(-1),
            KeyCode::Down | KeyCode::Char('j') => self.move_cursor(1),
            KeyCode::Char('g') | KeyCode::Home => {
                self.selection = 0;
                self.scroll = 0;
            }
            KeyCode::Char('G') | KeyCode::End => self.cursor_end(),
            KeyCode::Enter => self.activate(),
            // Open a file / backup (Inspect tab): the shared picker + MRU.
            KeyCode::Char('o') if self.current() == TabId::Inspect => {
                let recent = self.shell.recent(RecentMode::Inspect);
                self.open_picker =
                    Some(FilePicker::new(PickKind::Any, "Open file / backup").with_recent(recent));
            }
            // Rescan on the Inspect tab (the k9s `r`-to-refresh idiom).
            KeyCode::Char('r') if self.current() == TabId::Inspect => {
                use crate::controller::Controller as _;
                self.shell
                    .apply(crate::controller::app::AppAction::RefreshDevices);
                self.devices_loaded = true;
                self.refreshing_devices = true;
                self.status = Some("Looking for devices...".to_string());
                self.selection = 0;
            }
            _ => {}
        }
    }

    /// Open a picked path on the Inspect screen: a folder is a backup or Clonezilla image, a
    /// file an image, a listed disk its device.
    fn open_target(&mut self, path: std::path::PathBuf) {
        self.selection = 0;
        self.status = None;
        if path.exists() {
            // `exists()`, not `is_file()`: a raw device is neither a file nor a directory.
            self.inspect_open_path(path);
        } else {
            self.status = Some(format!("No such file or directory: {}", path.display()));
        }
    }

    /// Explain an open failure, naming elevation when that is the actual cause.
    /// A bare "Permission denied" on `/dev/sda` reads like a bug rather than the
    /// expected cost of raw device access.
    fn access_hint(what: &str, e: &std::io::Error) -> String {
        if e.kind() == std::io::ErrorKind::PermissionDenied {
            format!("{what}: {e} - raw device access needs elevation; re-run rb-cli tui elevated")
        } else {
            format!("{what}: {e}")
        }
    }

    fn switch_tab(&mut self, delta: isize) {
        let len = TABS.len() as isize;
        self.active = (((self.active as isize + delta) % len + len) % len) as usize;
        self.scroll = 0;
        self.on_tab_changed();
    }

    fn move_cursor(&mut self, delta: isize) {
        let rows = self.row_count();
        if rows > 0 {
            let max = rows as isize - 1;
            let next = (self.selection as isize + delta).clamp(0, max);
            self.selection = next as usize;
        } else if delta < 0 {
            self.scroll = self.scroll.saturating_sub(1);
        } else {
            let max = self.content_line_count().saturating_sub(1);
            self.scroll = (self.scroll + 1).min(max);
        }
    }

    fn cursor_end(&mut self) {
        let rows = self.row_count();
        if rows > 0 {
            self.selection = rows - 1;
        } else {
            self.scroll = self.content_line_count().saturating_sub(1);
        }
    }

    /// Enter: drill into the selected item / start the tab's action.
    fn activate(&mut self) {
        match self.current() {
            // Disk list: Enter opens the disk through the Inspect controller, its hardware
            // facts shown above its partition table (one Enter, one screen).
            TabId::Inspect if self.row_count() > 0 => {
                let slot = self.selection;
                self.selection = 0;
                self.inspect_open_device(slot);
            }
            _ => {}
        }
    }

    /// Quit, unless Commander holds staged edits: then its controller asks first, on its tab.
    fn request_quit(&mut self) {
        // Quitting kills the worker threads, so a write in flight would be cut off (LTU-002/003).
        if let Some(what) = self.running_write() {
            self.status = Some(format!(
                "{what} is still running; wait for it to finish (Esc on its screen cancels it) before quitting."
            ));
            return;
        }
        // Edit Mode's writes on a copy are saved or dropped by its question first.
        if let Some(ex) = self
            .explorer
            .as_mut()
            .filter(|e| e.has_unsaved_mode_edits())
        {
            ex.request_mode_close();
            return;
        }
        // The Explorer's staged queue gets the same question as Commander's.
        if let Some(ex) = self.explorer.as_mut().filter(|e| e.has_staged_edits()) {
            ex.request_quit();
            return;
        }
        if !self
            .commander
            .as_ref()
            .is_some_and(|c| c.has_staged_edits())
        {
            self.should_quit = true;
            return;
        }
        if let Some(idx) = TABS.iter().position(|t| t.0 == TabId::Commander) {
            if self.active != idx {
                self.active = idx;
                self.scroll = 0;
                self.on_tab_changed();
            }
        }
        if let Some(c) = self.commander.as_mut() {
            c.request_quit();
        }
    }

    /// The first job that writes something, named for the status line; quitting would cut it off.
    fn running_write(&self) -> Option<&'static str> {
        if self.task.is_active() {
            return Some("A task");
        }
        if self.commander.as_ref().is_some_and(|c| c.writing()) {
            return Some("A Commander write");
        }
        if self.explorer.as_ref().is_some_and(|e| e.writing()) {
            return Some("An Explorer write");
        }
        if self.inspect.as_ref().is_some_and(|i| i.writing()) {
            return Some("An Inspect tool");
        }
        if self.backup.as_ref().is_some_and(|b| b.busy()) {
            return Some("The backup");
        }
        if self.restore.as_ref().is_some_and(|r| r.busy()) {
            return Some("The restore");
        }
        if self.build_disk.as_ref().is_some_and(|b| b.ctl.is_running()) {
            return Some("The disk build");
        }
        if self.convert.as_ref().is_some_and(|c| c.ctl.is_running()) {
            return Some("The conversion");
        }
        #[cfg(feature = "optical")]
        if self.optical.as_ref().is_some_and(|o| o.ctl.is_running()) {
            return Some("The rip");
        }
        if self
            .archive
            .as_ref()
            .is_some_and(|a| a.ctl.is_extracting() || a.ctl.is_mounting())
        {
            return Some("The archive extraction");
        }
        None
    }

    /// Commander's Close: drop its controller and go back to the tab it was opened from.
    fn leave_commander_if_closed(&mut self) {
        if self.commander.as_ref().is_some_and(|c| c.quit()) {
            self.should_quit = true;
            return;
        }
        if !self.commander.as_ref().is_some_and(|c| c.closed()) {
            return;
        }
        self.commander = None;
        match self.tab_before_commander {
            Some(tab) => {
                self.active = tab;
                self.scroll = 0;
                self.on_tab_changed();
            }
            None => self.should_quit = true,
        }
    }

    /// Esc: unwind one level - cancel a running task, then close a drill-down, then quit.
    fn on_back(&mut self) {
        let here = self.current();
        if self.progress.as_ref().is_some_and(|p| p.tab == here) {
            self.cancel_progress();
        } else {
            self.request_quit();
        }
    }

    /// The bar, when it shows `tab`'s job; every screen shares the one slot (LTU-005).
    fn bar_for(&self, tab: TabId) -> Option<&Progress> {
        self.progress.as_ref().filter(|p| p.tab == tab)
    }

    /// The slot is free for `tab`'s bar: empty, or already that screen's.
    fn bar_free_for(&self, tab: TabId) -> bool {
        self.progress.as_ref().map_or(true, |p| p.tab == tab)
    }

    /// Drop `tab`'s bar, leaving another screen's running one alone.
    fn clear_bar(&mut self, tab: TabId) {
        if self.bar_for(tab).is_some() {
            self.progress = None;
        }
    }

    fn cancel_progress(&mut self) {
        // Only the job of the screen the Esc came from stops; another tab's run goes on (LTU-005).
        let here = self.current();
        match here {
            TabId::Backup => {
                if let Some(b) = self.backup.as_mut() {
                    use crate::controller::backup::BackupAction;
                    if b.ctl.is_running() {
                        b.act(BackupAction::Cancel);
                        b.cancel_note = true;
                    } else if b.ctl.start_pending() {
                        b.act(BackupAction::CancelPendingStart);
                    }
                }
            }
            TabId::Restore => self.restore_cancel(),
            TabId::Convert => {
                if let Some(c) = self.convert.as_mut() {
                    if c.ctl.is_running() {
                        c.act(crate::controller::convert::ConvertAction::Cancel);
                    }
                }
            }
            #[cfg(feature = "optical")]
            TabId::Optical => {
                if let Some(o) = self.optical.as_mut() {
                    if o.ctl.is_running() {
                        o.act(crate::controller::optical::OpticalAction::Cancel);
                    }
                }
            }
            _ => {}
        }
        if self.progress.as_ref().is_some_and(|p| p.tab == here) {
            self.progress = None;
        }
    }

    /// Land a finished device refresh on the status line.
    fn poll_devices(&mut self) {
        use crate::controller::Controller as _;
        let _ = self.shell.tick();
        if self.refreshing_devices && self.shell.devices_refreshing().is_none() {
            self.refreshing_devices = false;
            let n = self.shell.devices().len();
            self.selection = self.selection.min(n.saturating_sub(1));
            self.status = Some(match (self.shell.physical_devices_enabled(), n) {
                (false, _) => "This build opens image files only.".to_string(),
                (true, 0) => "No disk devices found; you can still open image files.".to_string(),
                (true, n) => format!("Refreshed: {n} device(s) found"),
            });
        }
    }

    /// List the devices the first time a tab needs them (a plain listing; nothing elevates).
    fn load_devices_once(&mut self) {
        if self.devices_loaded {
            return;
        }
        // The listing (DiskArbitration / IOKit, WMI) runs as the refresh job, not on the UI
        // thread the first visit froze (LTU-013).
        use crate::controller::Controller as _;
        self.shell
            .apply(crate::controller::app::AppAction::RefreshDevices);
        self.devices_loaded = true;
        self.refreshing_devices = true;
        self.status = Some("Looking for devices...".to_string());
    }

    /// Tests: show `devices` as the device list.
    #[cfg(test)]
    fn set_test_devices(&mut self, devices: Vec<DiskDevice>) {
        // The first visit's scan runs as a job; it lands first, or it would replace these later.
        use crate::controller::Controller as _;
        let start = std::time::Instant::now();
        while self.shell.devices_refreshing().is_some() && start.elapsed().as_secs() < 60 {
            std::thread::sleep(std::time::Duration::from_millis(5));
            let _ = self.shell.tick();
        }
        self.refreshing_devices = false;
        self.shell.set_devices(devices);
        self.devices_loaded = true;
    }

    /// Lazily load anything a freshly-shown tab needs; reset per-tab cursor.
    fn on_tab_changed(&mut self) {
        self.selection = 0;
        self.open_picker = None;
        self.drop_explorer();
        self.status = None;
        if self.current() == TabId::Inspect {
            self.load_devices_once();
            if self.inspect.is_none() {
                self.inspect = Some(InspectState::new(self.shell.recent_handle()));
            }
        }
        if self.current() == TabId::Backup {
            if self.backup.is_none() {
                self.backup = Some(BackupState::new(self.shell.recent_handle()));
            }
            self.load_devices_once();
        }
        if self.current() == TabId::Restore && self.restore.is_none() {
            self.restore = Some(RestoreState::new(self.shell.recent_handle()));
        }
        if self.current() == TabId::Build {
            if self.build_disk.is_none() {
                self.build_disk = Some(BuildDiskState::default());
            }
            self.load_devices_once();
        }
        if self.current() == TabId::Convert && self.convert.is_none() {
            self.convert = Some(ConvertState::default());
        }
        #[cfg(feature = "optical")]
        if self.current() == TabId::Optical && self.optical.is_none() {
            self.optical = Some(OpticalState::new(self.shell.recent_handle()));
        }
        if self.current() == TabId::Archives && self.archive.is_none() {
            self.archive = Some(ArchiveState::new(self.shell.recent_handle()));
        }
        if self.current() == TabId::Commander && self.commander.is_none() {
            self.commander = Some(commander::CommanderView::new());
        }
        if self.current() != TabId::Commander {
            self.tab_before_commander = Some(self.active);
        }
        if self.current() == TabId::Settings && self.settings.is_none() {
            self.settings = Some(SettingsState::open(self.shell.recent_handle()));
        }
    }

    /// New Disk keys: Up/Down pick an entry, Enter opens Build Disk on it.
    fn handle_newdisk_key(&mut self, code: KeyCode) -> bool {
        match code {
            KeyCode::Up => self.newdisk_sel = self.newdisk_sel.saturating_sub(1),
            KeyCode::Down => self.newdisk_sel = (self.newdisk_sel + 1).min(NEW_CLASSES.len() - 1),
            KeyCode::Enter => {
                let kind = NEW_CLASSES[self.newdisk_sel.min(NEW_CLASSES.len() - 1)].1;
                self.open_build_disk(kind);
            }
            _ => return false,
        }
        true
    }

    /// Switch to the Build Disk tab, started over with `kind` chosen, past its first step.
    fn open_build_disk(&mut self, kind: crate::controller::build_disk::DiskKind) {
        use crate::controller::build_disk::BuildDiskAction;
        let Some(at) = TABS.iter().position(|(t, _)| *t == TabId::Build) else {
            return;
        };
        self.active = at;
        self.on_tab_changed();
        let Some(b) = self.build_disk.as_mut() else {
            return;
        };
        // A running build keeps its screen; New Disk only lands on it.
        if b.ctl.is_running() {
            return;
        }
        // From the start, with the output asked for again: a `Next` from a Review step left
        // earlier would build a disk nobody saw (LTU-012 review).
        b.act(BuildDiskAction::BuildAnother);
        b.act(BuildDiskAction::SetKind(kind));
        b.act(BuildDiskAction::Next);
        b.sel = 0;
    }

    /// Whether the Inspect tab is showing its top-level selectable disk list.
    fn inspect_list_active(&self) -> bool {
        self.current() == TabId::Inspect && !self.inspect.as_ref().is_some_and(|s| s.source_open())
    }

    /// Number of selectable rows in the active tab (0 = the pane just scrolls).
    fn row_count(&self) -> usize {
        if self.inspect_list_active() {
            self.shell.devices().len()
        } else {
            0
        }
    }

    /// Per-frame update: feed the progress tracker and drop a finished task's
    /// worker (the bar stays until the user presses Esc, showing 100%).
    fn tick(&mut self) {
        self.poll_task();
        self.poll_devices();
        self.share_backup_tick();
        self.backup_tick();
        self.restore_tick();
        self.build_disk_tick();
        self.inspect_tick();
        // Drive the archives controller: a finished open or extraction becomes the status.
        self.archive_tick();
        self.convert_tick();
        #[cfg(feature = "optical")]
        self.optical_tick();
        if let Some(p) = &mut self.progress {
            let cur = p.shared.lock().map(|s| s.current).unwrap_or(0);
            p.tracker.record(cur, &p.label);
        }
        if let Some(c) = self.commander.as_mut() {
            c.tick();
        }
        if let Some(ex) = self.explorer.as_mut() {
            ex.tick();
        }
        self.after_explorer();
        self.leave_commander_if_closed();
    }

    // --- rendering -------------------------------------------------------

    /// Run `body` as a [`TuiTask`]; its returned closure updates the app when it ends.
    fn start_task(
        &mut self,
        label: impl Into<String>,
        body: impl FnOnce(&crate::controller::task::JobCtx) -> anyhow::Result<TaskDone> + Send + 'static,
    ) {
        let started = self
            .task
            .start(label, move |ctx| with_stderr_only_suppressed(|| body(ctx)));
        if let Err(busy) = started {
            self.report_task_status(busy.to_string());
        }
    }

    /// Put a task's status on the screen's line.
    fn report_task_status(&mut self, msg: String) {
        self.status = Some(msg);
    }

    /// Drop a closed Explorer, quit when it passed a quit, and take a transform's command line.
    fn after_explorer(&mut self) {
        let Some(ex) = self.explorer.as_mut() else {
            return;
        };
        if let Some(cmd) = ex.take_palette() {
            self.palette_input = Some(cmd);
        }
        if ex.quit() {
            self.should_quit = true;
        }
        if ex.closed() {
            self.drop_explorer();
        }
    }

    /// Close the Explorer; a copy its Edit Mode made (archive temp, CHD diff) goes with it.
    fn drop_explorer(&mut self) {
        if let Some(ex) = self.explorer.take() {
            ex.release();
        }
    }

    /// Apply a finished task, or report how it ended.
    fn poll_task(&mut self) {
        use crate::controller::task::TaskEnd;
        match self.task.poll() {
            Some(TaskEnd::Done(apply)) => apply(self),
            Some(TaskEnd::Failed { label, error }) => {
                self.report_task_status(format!("{label} failed: {error}"))
            }
            Some(TaskEnd::Cancelled { label }) => {
                self.report_task_status(format!("{label} cancelled."))
            }
            None => {}
        }
    }
}

/// Heuristic: does this content look like text (worth showing verbatim) rather
/// than binary (better as a hex dump)? A NUL byte or a high ratio of control
/// characters means binary.
fn looks_textual(bytes: &[u8]) -> bool {
    let sample = &bytes[..bytes.len().min(8192)];
    if sample.contains(&0) {
        return false;
    }
    let ctrl = sample
        .iter()
        .filter(|&&b| b < 0x20 && !matches!(b, b'\t' | b'\n' | b'\r'))
        .count();
    (ctrl as f64) / (sample.len() as f64) < 0.15
}

/// Read a disk's partition table without elevation, for the Inspect screen's fallback.
///
/// Returns the open error rather than an empty list: a raw device is unreadable
/// without elevation, and swallowing that produced an image view with no
/// partitions and no explanation - indistinguishable from a genuinely empty
/// disk. `Ok(_)` always has at least one row (a table-less image is reported as
/// one whole-volume row).
fn parse_partitions(path: &std::path::Path, total: u64) -> std::io::Result<Vec<PartRow>> {
    let Some(table) = crate::controller::inspect::read_table_unelevated(path)? else {
        // No detectable table: a raw single-volume image (superfloppy).
        return Ok(vec![PartRow {
            label: "Whole volume (no partition table)".to_string(),
            fs_hint: String::new(),
            size: total,
        }]);
    };
    if table.partitions.is_empty() {
        return Ok(vec![PartRow {
            label: format!("Whole volume ({})", table.type_name),
            fs_hint: table.type_name,
            size: total,
        }]);
    }
    Ok(table
        .partitions
        .into_iter()
        .enumerate()
        .map(|(k, p)| {
            let n = (k + 1) as u32;
            PartRow {
                label: format!("#{n}  {}", p.type_name),
                fs_hint: p.type_string.unwrap_or(p.type_name),
                size: p.size_bytes,
            }
        })
        .collect())
}

/// Rows a full-screen list shows at once: the PageUp / PageDown step.
fn page_step() -> usize {
    let rows = crossterm::terminal::size().map(|(_, r)| r).unwrap_or(24);
    (rows.saturating_sub(6) as usize).max(1)
}

/// A bordered pane block with the given (already-resolved) palette + border set.
/// The free-function form so shared components (e.g. [`FilePicker`]) can build
/// blocks without an `App` receiver.
fn pane_block_with(title: &str, pal: Palette, border: BorderSet) -> Block<'static> {
    Block::default()
        .borders(Borders::ALL)
        .border_set(border)
        .border_style(pal.accent())
        .title(Span::styled(
            format!(" {title} "),
            pal.accent()
                .add_modifier(Modifier::REVERSED | Modifier::BOLD),
        ))
}

/// The final path component (file / folder name) of a path string.
fn basename(path: &str) -> String {
    std::path::Path::new(path)
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| path.to_string())
}

/// Parse a `rb-cli` verb line and dispatch it (the command palette). Reuses the
/// same `no_binary_name` clap wrapper the interactive `terminal` REPL uses.
fn run_palette_command(input: &str) -> anyhow::Result<()> {
    use clap::Parser;
    #[derive(Parser)]
    #[command(name = "", no_binary_name = true, disable_help_subcommand = true)]
    struct PaletteCli {
        #[command(subcommand)]
        command: crate::cli::Command,
    }
    let argv = shell_words::split(input)?;
    if argv.is_empty() {
        return Ok(());
    }
    let parsed = PaletteCli::try_parse_from(&argv)?;
    crate::cli::dispatch(parsed.command)
}

/// A value drawn every frame but slow to work out (a validate that stats files), redone at most
/// twice a second (LTS-015).
#[derive(Default)]
struct Throttled(std::cell::RefCell<Option<(std::time::Instant, String)>>);

impl Throttled {
    fn get(&self, work: impl FnOnce() -> String) -> String {
        let mut slot = self.0.borrow_mut();
        let fresh = slot
            .as_ref()
            .is_some_and(|(at, _)| at.elapsed() < std::time::Duration::from_millis(500));
        if !fresh {
            *slot = Some((std::time::Instant::now(), work()));
        }
        slot.as_ref().map(|(_, v)| v.clone()).unwrap_or_default()
    }
}

fn expand_tilde(raw: &str) -> std::path::PathBuf {
    if let Some(rest) = raw.strip_prefix("~/") {
        if let Some(home) = dirs::home_dir() {
            return home.join(rest);
        }
    } else if raw == "~" {
        if let Some(home) = dirs::home_dir() {
            return home;
        }
    }
    std::path::PathBuf::from(raw)
}

/// Center a `width` x `height` rect inside `area` (used for the help overlay).
fn centered_rect(width: u16, height: u16, area: Rect) -> Rect {
    let vertical = Layout::vertical([Constraint::Length(height)])
        .flex(Flex::Center)
        .split(area);
    Layout::horizontal([Constraint::Length(width)])
        .flex(Flex::Center)
        .split(vertical[0])[0]
}

#[cfg(test)]
mod tests;
