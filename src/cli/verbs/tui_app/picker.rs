//! The file picker the screens share: browse folders, pick a file or folder, type a path.

use super::*;

/// One row in the Browse file navigator.
pub(super) struct BrowseEntry {
    pub(super) name: String,
    pub(super) is_dir: bool,
    /// A directory that is itself a rusty-backup (holds `metadata.json`).
    pub(super) is_backup: bool,
    /// The synthetic "[Use this directory]" row (directory-pick mode only).
    pub(super) select_current: bool,
    pub(super) path: std::path::PathBuf,
}

/// What a [`FilePicker`] is allowed to confirm.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum PickKind {
    /// An existing file or directory (open: image file or backup folder).
    Any,
    /// An existing file (import source).
    File,
    /// An existing directory (export destination).
    Dir,
    /// A file to write: not a directory, in a folder that exists.
    Save,
}

/// The outcome of feeding a key to a [`FilePicker`].
pub(super) enum PickResult {
    Cancel,
    Confirm(std::path::PathBuf),
}

/// A shared modal file/path picker used by every path dialog (Open, Export,
/// Import). Offers a text input, an optional recent-files (MRU) list, and a
/// **Tab-to-browse** filesystem navigator - so all dialogs behave identically.
pub(super) struct FilePicker {
    pub(super) kind: PickKind,
    pub(super) title: String,
    pub(super) input: String,
    pub(super) error: Option<String>,
    /// Optional recent list (Open only); empty means no recent group.
    pub(super) recent: Vec<String>,
    pub(super) recent_sel: usize,
    /// Browse sub-mode.
    pub(super) browse: bool,
    pub(super) dir: std::path::PathBuf,
    pub(super) entries: Vec<BrowseEntry>,
    pub(super) sel: usize,
    /// While browsing in Dir mode: the name being typed for a new folder.
    pub(super) new_folder: Option<String>,
    /// The flow suite's answer (`controller::picks`), given on the [`SCRIPTED_PICK`] key.
    pub(super) scripted: Option<std::path::PathBuf>,
    /// The existing file a Save pick was told about, so the next confirm replaces it.
    pub(super) replace_ok: Option<std::path::PathBuf>,
    /// The flow suite answered; its script handles any replace question itself.
    pub(super) scripted_answer: bool,
    /// The controller behind this Save asks before replacing, so the picker does not ask too.
    pub(super) owner_asks: bool,
}

/// Set when a picker with a scripted answer opens; the run loop then sends it [`SCRIPTED_PICK`].
pub(super) static SCRIPTED_OPEN: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// The key no terminal sends, which makes a scripted picker confirm its answer.
pub(super) const SCRIPTED_PICK: KeyCode = KeyCode::Null;

impl FilePicker {
    pub(super) fn new(kind: PickKind, title: impl Into<String>) -> Self {
        // Not every TUI picker comes from a controller's purpose, so only a `*` line answers.
        let scripted = crate::controller::picks::scripted("").flatten();
        if scripted.is_some() {
            SCRIPTED_OPEN.store(true, std::sync::atomic::Ordering::Relaxed);
        }
        FilePicker {
            kind,
            title: title.into(),
            input: String::new(),
            error: None,
            recent: Vec::new(),
            recent_sel: 0,
            browse: false,
            dir: dirs::home_dir().unwrap_or_else(|| std::path::PathBuf::from("/")),
            entries: Vec::new(),
            sel: 0,
            new_folder: None,
            scripted,
            replace_ok: None,
            scripted_answer: false,
            owner_asks: false,
        }
    }

    /// For a Save whose controller confirms the replace itself (the disk writer, Optical).
    pub(super) fn owner_asks_replace(mut self) -> Self {
        self.owner_asks = true;
        self
    }
    pub(super) fn with_recent(mut self, recent: Vec<String>) -> Self {
        self.recent = recent;
        self
    }

    pub(super) fn page(&self) -> usize {
        let rows = crossterm::terminal::size().map(|(_, r)| r).unwrap_or(24);
        (rows.saturating_sub(6) as usize).max(1)
    }

    /// Feed a key. Returns `Some(Cancel/Confirm)` when the dialog is done.
    pub(super) fn handle_key(&mut self, code: KeyCode) -> Option<PickResult> {
        if code == SCRIPTED_PICK {
            let path = self.scripted.take()?;
            self.scripted_answer = true;
            self.browse = false;
            self.input = path.display().to_string();
            return self.confirm_input();
        }
        if self.browse {
            return self.browse_key(code);
        }
        match code {
            KeyCode::Esc => Some(PickResult::Cancel),
            KeyCode::Enter => self.confirm_input(),
            KeyCode::Tab => {
                self.enter_browse();
                None
            }
            KeyCode::Up => {
                self.recent_sel = self.recent_sel.saturating_sub(1);
                None
            }
            KeyCode::Down => {
                if !self.recent.is_empty() {
                    self.recent_sel = (self.recent_sel + 1).min(self.recent.len() - 1);
                }
                None
            }
            KeyCode::Backspace => {
                self.input.pop();
                self.error = None;
                None
            }
            KeyCode::Char(c) if !c.is_control() => {
                self.input.push(c);
                self.error = None;
                None
            }
            _ => None,
        }
    }

    pub(super) fn confirm_input(&mut self) -> Option<PickResult> {
        let raw = if !self.input.trim().is_empty() {
            self.input.trim().to_string()
        } else if let Some(p) = self.recent.get(self.recent_sel) {
            p.clone()
        } else {
            self.error = Some("Type a path, or Tab to browse.".to_string());
            return None;
        };
        self.validate(expand_tilde(&raw))
    }

    pub(super) fn validate(&mut self, path: std::path::PathBuf) -> Option<PickResult> {
        let ok = match self.kind {
            PickKind::Any => path.exists(),
            // A raw device (`/dev/sda`, `/dev/disk0`) is neither a regular file
            // nor a directory, so `is_file()` rejected every one of them with
            // "No such file" - for something plainly present. Accepting
            // "exists and is not a directory" lets a device be typed wherever an
            // image can be, which is what makes Commander able to open a raw
            // partition at all. Everything downstream already copes: the
            // partition probe reads through a plain reader, and sizes come from
            // seeking rather than `metadata.len()` (which is 0 for a device).
            PickKind::File => path.exists() && !path.is_dir(),
            PickKind::Dir => path.is_dir(),
            PickKind::Save => {
                let parent = path.parent().filter(|p| !p.as_os_str().is_empty());
                !path.is_dir() && parent.is_some_and(|p| p.is_dir())
            }
        };
        if ok && self.kind == PickKind::Save {
            self.confirm_save(path)
        } else if ok {
            Some(PickResult::Confirm(path))
        } else {
            let what = match self.kind {
                PickKind::Dir => "directory",
                PickKind::File | PickKind::Save => "file",
                PickKind::Any => "path",
            };
            // Distinguish "wrong kind" from "absent"; the old message claimed
            // absence for both.
            self.error = Some(if path.exists() {
                format!("Not a {what}: {}", path.display())
            } else {
                format!("No such {what}: {}", path.display())
            });
            None
        }
    }

    /// A Save onto an existing file takes a second confirm, as a native save panel asks (LTU-008).
    pub(super) fn confirm_save(&mut self, path: std::path::PathBuf) -> Option<PickResult> {
        let asked = self.replace_ok.as_deref() == Some(path.as_path());
        if path.is_file() && !asked && !self.scripted_answer && !self.owner_asks {
            let name = path.file_name().map(|n| n.to_string_lossy().into_owned());
            self.error = Some(format!(
                "{} already exists. Press Enter again to replace it.",
                name.unwrap_or_else(|| path.display().to_string())
            ));
            self.replace_ok = Some(path);
            return None;
        }
        Some(PickResult::Confirm(path))
    }

    pub(super) fn enter_browse(&mut self) {
        let typed = expand_tilde(self.input.trim());
        let start = if !self.input.trim().is_empty() && typed.is_dir() {
            typed
        } else if let Some(parent) = typed.parent().filter(|p| p.is_dir()) {
            parent.to_path_buf()
        } else {
            self.dir.clone()
        };
        self.browse = true;
        self.sel = 0;
        self.populate(start);
    }

    pub(super) fn populate(&mut self, dir: std::path::PathBuf) {
        let mut entries = Vec::new();
        // Directory-pick mode: a row to choose the directory you're standing in.
        if self.kind == PickKind::Dir {
            entries.push(BrowseEntry {
                name: "[Use this directory]".to_string(),
                is_dir: true,
                is_backup: false,
                select_current: true,
                path: dir.clone(),
            });
        }
        if let Some(parent) = dir.parent() {
            entries.push(BrowseEntry {
                name: "..".to_string(),
                is_dir: true,
                is_backup: false,
                select_current: false,
                path: parent.to_path_buf(),
            });
        }
        match std::fs::read_dir(&dir) {
            Ok(rd) => {
                let mut items: Vec<BrowseEntry> = rd
                    .flatten()
                    .filter_map(|e| {
                        let name = e.file_name().to_string_lossy().into_owned();
                        if name.starts_with('.') {
                            return None;
                        }
                        let path = e.path();
                        let is_dir = path.is_dir();
                        let is_backup = is_dir && path.join("metadata.json").is_file();
                        Some(BrowseEntry {
                            name,
                            is_dir,
                            is_backup,
                            select_current: false,
                            path,
                        })
                    })
                    .collect();
                items.sort_by(|a, b| {
                    b.is_dir
                        .cmp(&a.is_dir)
                        .then_with(|| a.name.to_lowercase().cmp(&b.name.to_lowercase()))
                });
                entries.extend(items);
                self.error = None;
            }
            Err(e) => self.error = Some(format!("{}: {e}", dir.display())),
        }
        self.dir = dir;
        self.entries = entries;
    }

    pub(super) fn browse_key(&mut self, code: KeyCode) -> Option<PickResult> {
        // New-folder name sub-prompt (Dir mode).
        if self.new_folder.is_some() {
            match code {
                KeyCode::Esc => self.new_folder = None,
                KeyCode::Enter => self.create_folder(),
                KeyCode::Backspace => {
                    if let Some(n) = self.new_folder.as_mut() {
                        n.pop();
                    }
                }
                KeyCode::Char(c) if !c.is_control() => {
                    if let Some(n) = self.new_folder.as_mut() {
                        n.push(c);
                    }
                }
                _ => {}
            }
            return None;
        }

        let page = self.page();
        let last = self.entries.len().saturating_sub(1);
        match code {
            KeyCode::Esc | KeyCode::Tab => {
                self.browse = false;
                self.error = None;
                None
            }
            // Make a new folder here (destination-directory mode only).
            KeyCode::Char('n') if self.kind == PickKind::Dir => {
                self.new_folder = Some(String::new());
                None
            }
            KeyCode::Up => {
                self.sel = self.sel.saturating_sub(1);
                None
            }
            KeyCode::Down => {
                if !self.entries.is_empty() {
                    self.sel = (self.sel + 1).min(last);
                }
                None
            }
            KeyCode::PageUp => {
                self.sel = self.sel.saturating_sub(page);
                None
            }
            KeyCode::PageDown => {
                if !self.entries.is_empty() {
                    self.sel = (self.sel + page).min(last);
                }
                None
            }
            KeyCode::Home => {
                self.sel = 0;
                None
            }
            KeyCode::End => {
                self.sel = last;
                None
            }
            KeyCode::Backspace | KeyCode::Left => {
                if let Some(parent) = self.dir.parent().map(|p| p.to_path_buf()) {
                    self.populate(parent);
                    self.sel = 0;
                }
                None
            }
            KeyCode::Enter | KeyCode::Right => self.browse_activate(),
            _ => None,
        }
    }

    pub(super) fn browse_activate(&mut self) -> Option<PickResult> {
        let e = self.entries.get(self.sel)?;
        if e.select_current {
            return Some(PickResult::Confirm(self.dir.clone()));
        }
        let (path, is_dir, is_backup) = (e.path.clone(), e.is_dir, e.is_backup);
        match self.kind {
            // Dir mode: descend into directories; files are inert.
            PickKind::Dir => {
                if is_dir {
                    self.populate(path);
                    self.sel = 0;
                }
                None
            }
            // File mode: descend dirs, confirm files; Save asks before replacing the file picked.
            PickKind::File | PickKind::Save => {
                if is_dir {
                    self.populate(path);
                    self.sel = 0;
                    None
                } else if self.kind == PickKind::Save {
                    self.confirm_save(path)
                } else {
                    Some(PickResult::Confirm(path))
                }
            }
            // Any mode: a backup folder confirms; other dirs descend; files confirm.
            PickKind::Any => {
                if is_dir && !is_backup {
                    self.populate(path);
                    self.sel = 0;
                    None
                } else {
                    Some(PickResult::Confirm(path))
                }
            }
        }
    }

    /// Create the pending new folder inside the current browse directory, then
    /// refresh and select it.
    pub(super) fn create_folder(&mut self) {
        let name = self.new_folder.take().unwrap_or_default();
        let name = name.trim();
        if name.is_empty() {
            return;
        }
        let target = self.dir.join(name);
        match std::fs::create_dir(&target) {
            Ok(()) => {
                let dir = self.dir.clone();
                self.populate(dir);
                if let Some(idx) = self.entries.iter().position(|e| e.path == target) {
                    self.sel = idx;
                }
            }
            Err(e) => self.error = Some(format!("create folder: {e}")),
        }
    }

    pub(super) fn draw(&self, frame: &mut Frame, area: Rect, pal: Palette, border: BorderSet) {
        if self.browse {
            self.draw_browse(frame, area, pal, border);
        } else {
            self.draw_input(frame, area, pal, border);
        }
    }

    pub(super) fn draw_input(
        &self,
        frame: &mut Frame,
        area: Rect,
        pal: Palette,
        border: BorderSet,
    ) {
        let list_rows = self.recent.len().min(8) as u16;
        let has_recent = !self.recent.is_empty();
        // Content lines: Path + error + hint (3), plus "Recent:" header + list
        // when a recent group is shown. Borders add 2.
        let body_h = if has_recent { 4 + list_rows } else { 3 };
        let popup = centered_rect(70, body_h + 2, area);

        let mut lines = vec![
            Line::from(vec![
                Span::styled("Path: ", pal.accent()),
                Span::raw(self.input.clone()),
                Span::styled(" ", pal.accent().add_modifier(Modifier::REVERSED)),
            ]),
            if let Some(err) = &self.error {
                Line::styled(format!("  {err}"), pal.warn())
            } else {
                Line::raw("")
            },
        ];
        if has_recent {
            lines.push(Line::styled("Recent:", pal.dim()));
            for (i, p) in self.recent.iter().take(8).enumerate() {
                let marker = if i == self.recent_sel { "> " } else { "  " };
                let style = if i == self.recent_sel {
                    Style::default().add_modifier(Modifier::REVERSED | Modifier::BOLD)
                } else {
                    Style::default()
                };
                lines.push(Line::styled(format!("{marker}{}", basename(p)), style));
            }
        }
        lines.push(Line::styled(
            "Enter confirm   Tab browse   Esc cancel",
            pal.dim(),
        ));

        frame.render_widget(Clear, popup);
        frame.render_widget(
            Paragraph::new(Text::from(lines)).block(pane_block_with(&self.title, pal, border)),
            popup,
        );
    }

    pub(super) fn draw_browse(
        &self,
        frame: &mut Frame,
        area: Rect,
        pal: Palette,
        border: BorderSet,
    ) {
        let popup = centered_rect(72, area.height.saturating_sub(4).clamp(8, 20), area);
        let visible = popup.height.saturating_sub(4) as usize;
        let start = self.sel.saturating_sub(visible.saturating_sub(1));

        let mut lines = vec![Line::styled(
            format!("Dir: {}", self.dir.display()),
            pal.accent().add_modifier(Modifier::BOLD),
        )];
        if let Some(err) = &self.error {
            lines.push(Line::styled(format!("  {err}"), pal.warn()));
        }
        if self.entries.is_empty() {
            lines.push(Line::styled("  (empty)", pal.dim()));
        } else {
            for (i, e) in self.entries.iter().enumerate().skip(start).take(visible) {
                let label = if e.select_current {
                    e.name.clone()
                } else if e.is_backup {
                    format!("[backup] {}", e.name)
                } else if e.is_dir {
                    format!("{}/", e.name)
                } else {
                    e.name.clone()
                };
                let marker = if i == self.sel { "> " } else { "  " };
                let base = if e.is_dir {
                    pal.accent()
                } else {
                    Style::default()
                };
                let style = if i == self.sel {
                    base.add_modifier(Modifier::REVERSED | Modifier::BOLD)
                } else {
                    base
                };
                lines.push(Line::styled(format!("{marker}{label}"), style));
            }
        }
        let hint = if self.kind == PickKind::Dir {
            "Enter open/pick   n new folder   Bksp up   Tab back   Esc cancel"
        } else {
            "Enter open/pick   Bksp up   Up/Dn move   Tab back   Esc cancel"
        };
        lines.push(Line::styled(hint, pal.dim()));

        frame.render_widget(Clear, popup);
        frame.render_widget(
            Paragraph::new(Text::from(lines)).block(pane_block_with("Browse", pal, border)),
            popup,
        );

        // New-folder name prompt.
        if let Some(name) = &self.new_folder {
            let np = centered_rect(52, 5, area);
            frame.render_widget(Clear, np);
            frame.render_widget(
                Paragraph::new(Text::from(vec![
                    Line::raw(""),
                    Line::from(vec![
                        Span::styled("  Name: ", pal.accent()),
                        Span::raw(name.clone()),
                        Span::styled(" ", pal.accent().add_modifier(Modifier::REVERSED)),
                    ]),
                    Line::styled("  Enter create   Esc cancel", pal.dim()),
                ]))
                .block(pane_block_with("New folder", pal, border)),
                np,
            );
        }
    }
}
