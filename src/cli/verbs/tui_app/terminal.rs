//! What the terminal can show (box glyphs, colour, minimum size) and keeping stderr off it.

use super::*;

/// ASCII fallback border set (`+ - |`) for terminals that can't be trusted
/// with Unicode box-drawing glyphs - a serial console, the MiSTer framebuffer,
/// an old vt. Capable terminals get [`border::ROUNDED`] instead; see
/// [`choose_border_set`].
pub(super) const ASCII_BORDER: border::Set = border::Set {
    top_left: "+",
    top_right: "+",
    bottom_left: "+",
    bottom_right: "+",
    vertical_left: "|",
    vertical_right: "|",
    horizontal_top: "-",
    horizontal_bottom: "-",
};

/// Below this the layout can't render usefully, so we show a resize hint
/// instead (the conventional minimum-terminal guard).
pub(super) const MIN_WIDTH: u16 = 64;
pub(super) const MIN_HEIGHT: u16 = 18;

/// Pick the border glyphs by terminal capability - the "design in layers,
/// degrade gracefully" convention. Modern UTF-8 terminals get clean rounded
/// box-drawing (as lazygit / k9s / htop use); terminals we can't trust with
/// UTF-8 fall back to [`ASCII_BORDER`]. `RB_TUI_ASCII=1` forces the fallback.
pub(super) fn choose_border_set() -> BorderSet {
    if std::env::var_os("RB_TUI_ASCII").is_some() {
        return ASCII_BORDER;
    }
    if locale_is_utf8() {
        border::ROUNDED
    } else {
        ASCII_BORDER
    }
}

/// True if the effective POSIX locale advertises UTF-8. Honors the standard
/// precedence: the first of `LC_ALL` / `LC_CTYPE` / `LANG` that is set and
/// non-empty decides (so `LC_ALL=C` correctly overrides a UTF-8 `LANG`).
pub(super) fn locale_is_utf8() -> bool {
    for key in ["LC_ALL", "LC_CTYPE", "LANG"] {
        if let Some(val) = std::env::var_os(key) {
            let val = val.to_string_lossy();
            if val.is_empty() {
                continue;
            }
            let val = val.to_ascii_lowercase();
            return val.contains("utf-8") || val.contains("utf8");
        }
    }
    false
}

/// crossterm writes every colour as `38;5;N`, which an 8/16-colour terminal cannot parse at all.
///
/// Keyed on the OS as well as `$TERM`: no terminal shipped for Mac OS X 10.5 or earlier does 256
/// colours, and third-party ones (iTerm) report a `$TERM` no blocklist can enumerate.
pub(super) fn low_color_terminal() -> bool {
    const LOW: [&str; 5] = ["xterm-color", "vt100", "vt102", "ansi", "dumb"];
    if std::env::var("TERM").map(|t| LOW.contains(&t.as_str())) == Ok(true) {
        return true;
    }
    // Only on a version we positively read: an unknown one keeps colour rather than dropping it.
    cfg!(target_vendor = "apple") && crate::controller::app::host_known_older_than(10, 6)
}

/// Semantic 16-color palette. Colors *reinforce* meaning already carried by
/// layout and reversed video; they never carry it alone. Honors `$NO_COLOR` by
/// collapsing every slot to the terminal default.
#[derive(Clone, Copy)]
pub(super) struct Palette {
    pub(super) color: bool,
}

impl Palette {
    pub(super) fn detect() -> Self {
        Palette {
            color: std::env::var_os("NO_COLOR").is_none() && !low_color_terminal(),
        }
    }
    pub(super) fn styled(self, c: Color) -> Style {
        if self.color {
            Style::default().fg(c)
        } else {
            Style::default()
        }
    }
    pub(super) fn accent(self) -> Style {
        self.styled(Color::Cyan)
    }
    pub(super) fn dim(self) -> Style {
        self.styled(Color::DarkGray)
    }
    pub(super) fn warn(self) -> Style {
        self.styled(Color::Yellow)
    }
}

/// Stderr pointed at the null device until dropped, so a worker's advisories cannot scribble on the screen.
/// One count with the task bodies' mute, so two in flight cannot restore each other's saved copy.
#[cfg(unix)]
pub(super) struct MutedStderr {
    pub(super) _guard: StderrMute,
}

#[cfg(unix)]
impl MutedStderr {
    pub(super) fn new() -> Option<Self> {
        Some(MutedStderr {
            _guard: StderrMute::enter(),
        })
    }
}

#[cfg(not(unix))]
pub(super) struct MutedStderr;

#[cfg(not(unix))]
impl MutedStderr {
    pub(super) fn new() -> Option<Self> {
        Some(MutedStderr)
    }
}

/// For task bodies on a worker: silence stderr only, since stdout carries the TUI's own drawing.
#[cfg(unix)]
pub(super) fn with_stderr_only_suppressed<T>(f: impl FnOnce() -> T) -> T {
    let _muted = StderrMute::enter();
    f()
}

/// How many task bodies have stderr muted, and the real stderr saved by the first of them.
#[cfg(unix)]
pub(super) static STDERR_MUTE: std::sync::Mutex<(usize, i32)> = std::sync::Mutex::new((0, -1));

/// Mutes stderr while alive; the last one out restores it, on a panic too (LTU-009).
#[cfg(unix)]
pub(super) struct StderrMute(bool);

#[cfg(unix)]
impl StderrMute {
    pub(super) fn enter() -> Self {
        use std::os::unix::io::AsRawFd;
        let mut state = STDERR_MUTE.lock().unwrap_or_else(|p| p.into_inner());
        if state.0 == 0 {
            let Ok(devnull) = std::fs::OpenOptions::new().write(true).open("/dev/null") else {
                return StderrMute(false);
            };
            // SAFETY: plain descriptor calls on stderr and a file this function holds open.
            let saved = unsafe { libc::dup(libc::STDERR_FILENO) };
            if saved < 0 {
                return StderrMute(false);
            }
            unsafe { libc::dup2(devnull.as_raw_fd(), libc::STDERR_FILENO) };
            state.1 = saved;
        }
        state.0 += 1;
        StderrMute(true)
    }
}

#[cfg(unix)]
impl Drop for StderrMute {
    fn drop(&mut self) {
        if !self.0 {
            return;
        }
        let mut state = STDERR_MUTE.lock().unwrap_or_else(|p| p.into_inner());
        state.0 -= 1;
        if state.0 == 0 && state.1 >= 0 {
            // SAFETY: `state.1` is the descriptor `enter` saved and nothing else closes.
            unsafe {
                libc::dup2(state.1, libc::STDERR_FILENO);
                libc::close(state.1);
            }
            state.1 = -1;
        }
    }
}

#[cfg(not(unix))]
pub(super) fn with_stderr_only_suppressed<T>(f: impl FnOnce() -> T) -> T {
    f()
}
