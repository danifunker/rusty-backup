//! Which Windows GUI is running: the egui app or the native Win32 shell.
//!
//! The two ship as separate packages (their own installer, ZIP, Add/Remove Programs entry and
//! "Open with" ProgId) until the Win32 shell replaces egui (docs/win32_shell_plan.md, slice 9).
//! Everything that differs between them is keyed here, by the running exe's file name.

/// One of the two Windows GUIs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WindowsGui {
    Egui,
    Win32,
}

impl WindowsGui {
    /// The GUI this process is, from its exe name; anything else (rb-cli, tests) counts as egui.
    pub fn current() -> Self {
        let exe = std::env::current_exe().ok();
        let name = exe
            .as_ref()
            .and_then(|p| p.file_name())
            .and_then(|n| n.to_str());
        Self::from_exe_name(name.unwrap_or_default())
    }

    pub fn from_exe_name(name: &str) -> Self {
        if name.eq_ignore_ascii_case(Self::Win32.exe_name()) {
            Self::Win32
        } else {
            Self::Egui
        }
    }

    /// The name Explorer's "Open with", Start and Add/Remove Programs show: the app is just Rusty Backup.
    pub fn app_name(self) -> &'static str {
        "Rusty Backup"
    }

    pub fn exe_name(self) -> &'static str {
        match self {
            Self::Egui => "rusty-backup.exe",
            Self::Win32 => "rusty-backup-win32.exe",
        }
    }

    /// Release asset prefix, before `-<arch>-<version>.zip` (`.github/workflows/release.yml`).
    pub fn zip_prefix(self) -> &'static str {
        match self {
            Self::Egui => "Rusty-Backup-windows",
            Self::Win32 => "Rusty-Backup-Win32-windows",
        }
    }

    /// The Inno `AppId`; must match `installer/rusty-backup.iss` / `rusty-backup-win32.iss`.
    pub fn app_id(self) -> &'static str {
        match self {
            Self::Egui => "{8F3A1C2E-5B7D-4E9A-9C1F-2D6B8A4E7F10}",
            Self::Win32 => "{D9A96B8F-A4DA-49F7-A1BB-9BC1BF5E9CDC}",
        }
    }

    /// The ProgId its file associations register under, and its description.
    pub fn progid(self) -> (&'static str, &'static str) {
        match self {
            Self::Egui => ("RustyBackup.DiskImage", "Rusty Backup Disk Image"),
            // The key stays, so an older build's registration is overwritten rather than orphaned.
            Self::Win32 => ("RustyBackup.Win32.DiskImage", "Rusty Backup Disk Image"),
        }
    }
}

/// The Win32 app's name until 2026-12, on its Start-menu folder and shortcuts.
pub const LEGACY_WIN32_NAME: &str = "Rusty Backup (Win32)";

/// Renames, in order, that move the old installer's shortcuts to the app's name: the shortcuts in
/// the Start-menu folder, then the folder, then the desktop shortcut. Apply each only if its source
/// exists and its destination doesn't.
pub fn legacy_shortcut_renames(
    programs: &std::path::Path,
    desktop: &std::path::Path,
) -> Vec<(std::path::PathBuf, std::path::PathBuf)> {
    let old = LEGACY_WIN32_NAME;
    let new = WindowsGui::Win32.app_name();
    let old_dir = programs.join(old);
    vec![
        (
            old_dir.join(format!("{old}.lnk")),
            old_dir.join(format!("{new}.lnk")),
        ),
        (
            old_dir.join(format!("Uninstall {old}.lnk")),
            old_dir.join(format!("Uninstall {new}.lnk")),
        ),
        (old_dir, programs.join(new)),
        (
            desktop.join(format!("{old}.lnk")),
            desktop.join(format!("{new}.lnk")),
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::{legacy_shortcut_renames, WindowsGui};
    use std::path::Path;

    #[test]
    fn the_app_is_just_rusty_backup() {
        assert_eq!(WindowsGui::Win32.app_name(), "Rusty Backup");
        assert_eq!(WindowsGui::Win32.progid().1, "Rusty Backup Disk Image");
        // The registry key is unchanged so re-registering replaces the old entry.
        assert_eq!(WindowsGui::Win32.progid().0, "RustyBackup.Win32.DiskImage");
    }

    #[test]
    fn old_shortcuts_move_to_the_new_name() {
        let r = legacy_shortcut_renames(Path::new("P"), Path::new("D"));
        let names: Vec<(String, String)> = r
            .iter()
            .map(|(a, b)| (a.display().to_string(), b.display().to_string()))
            .collect();
        let sep = std::path::MAIN_SEPARATOR;
        let j = |parts: &[&str]| parts.join(&sep.to_string());
        assert_eq!(
            names[0],
            (
                j(&["P", "Rusty Backup (Win32)", "Rusty Backup (Win32).lnk"]),
                j(&["P", "Rusty Backup (Win32)", "Rusty Backup.lnk"])
            )
        );
        assert_eq!(
            names[2],
            (j(&["P", "Rusty Backup (Win32)"]), j(&["P", "Rusty Backup"]))
        );
        assert_eq!(
            names[3],
            (
                j(&["D", "Rusty Backup (Win32).lnk"]),
                j(&["D", "Rusty Backup.lnk"])
            )
        );
    }

    #[test]
    fn exe_name_picks_the_gui() {
        assert_eq!(
            WindowsGui::from_exe_name("rusty-backup-win32.exe"),
            WindowsGui::Win32
        );
        assert_eq!(
            WindowsGui::from_exe_name("RUSTY-BACKUP-WIN32.EXE"),
            WindowsGui::Win32
        );
        assert_eq!(
            WindowsGui::from_exe_name("rusty-backup.exe"),
            WindowsGui::Egui
        );
        assert_eq!(WindowsGui::from_exe_name("rb-cli.exe"), WindowsGui::Egui);
    }
}
