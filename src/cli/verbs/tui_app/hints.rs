//! The key hints: one table per screen, drawn by the footer and the `?` overlay.

// ---------------------------------------------------------------- key hints --
//
// One table per screen, and both the footer and the `?` overlay render from it.
// They used to be written out by hand in each draw fn, which is how `E` (edit)
// came to exist in the key handler and nowhere on screen at all: there was no
// place that had to list it. A binding added here shows up in both, or in
// neither - it cannot show up in one.

/// One key binding, as shown in the footer strip and the `?` window.
pub(super) struct KeyHint {
    /// Printable key, e.g. `"d"`, `"F2"`, `"Up/Down"`.
    pub(super) keys: &'static str,
    /// What it does, phrased to fit a footer strip.
    pub(super) desc: &'static str,
}

pub(super) const fn hint(keys: &'static str, desc: &'static str) -> KeyHint {
    KeyHint { keys, desc }
}

/// Keys that work on every screen. Appended to each context in the `?` window,
/// and deliberately left out of the footer strip, which has no room to repeat
/// them on every screen.
pub(super) const HINTS_GLOBAL: &[KeyHint] = &[
    hint("?", "This key list  (also F1)"),
    hint(":", "Command palette - run any rb-cli verb"),
    hint("q", "Quit"),
    hint("Ctrl-C", "Quit immediately"),
];

pub(super) const HINTS_EDITOR: &[KeyHint] = &[
    hint("F2", "Save"),
    hint("F3", "Line endings (LF/CRLF/CR)"),
    hint("Esc", "Close  (prompts if modified)"),
    hint("Arrows", "Move cursor"),
    hint("PgUp/PgDn", "Page up / down"),
    hint("Home/End", "Start / end of line"),
    hint("Enter", "New line"),
    hint("Tab", "Insert four spaces"),
    hint("Backspace", "Delete back  (Del deletes forward)"),
];

pub(super) const HINTS_INSPECT_DISKS: &[KeyHint] = &[
    hint("Up/Down", "Move  (also k/j)"),
    hint("Enter", "Open the disk's partition table and tools"),
    hint("o", "Open an image file, backup folder or Clonezilla image"),
    hint("R", "Open a remote image (an rb-cli serve daemon)"),
    hint("r", "Rescan disks"),
    hint("g/G", "Top / bottom  (also Home/End)"),
];

pub(super) const HINTS_TAB: &[KeyHint] = &[
    hint("Left/Right", "Previous / next tab  (also h/l, Tab)"),
    hint("1-9", "Jump to a tab by number"),
    hint("Up/Down", "Move selection / scroll  (also k/j)"),
    hint("g/G", "Top / bottom  (also Home/End)"),
    hint("Enter", "Open / activate"),
    hint("Esc", "Back, or cancel a running task"),
];

/// Render hints as a single footer strip, clipped to `width`.
///
/// Drops whole hints rather than cutting one mid-word, and appends `?` as the
/// last thing standing so there is always a route to the full list even on a
/// narrow terminal.
pub(super) fn footer_strip(hints: &[KeyHint], width: usize) -> String {
    const TAIL: &str = "  ?=keys";
    let budget = width.saturating_sub(TAIL.len() + 1);
    let mut out = String::new();
    for h in hints {
        let piece = format!(" {} {} ", h.keys, h.desc);
        if out.chars().count() + piece.chars().count() > budget {
            break;
        }
        out.push_str(&piece);
    }
    out.push_str(TAIL);
    out
}
