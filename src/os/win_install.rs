//! Windows installed-build helpers.
//!
//! Distinguishes an Inno per-user install from a portable ZIP copy, and keeps
//! the installer's Add/Remove Programs (ARP) entry accurate after an in-app
//! self-update bypasses the installer. See `docs/windows_self_update.md`.

use std::io;

use winreg::enums::{HKEY_CURRENT_USER, KEY_READ, KEY_WRITE};
use winreg::RegKey;

/// Inno's per-user uninstall entry for the running GUI (`_is1` is Inno's suffix on the `AppId`).
fn uninstall_subkey() -> String {
    let id = crate::os::windows_gui::WindowsGui::current().app_id();
    format!("Software\\Microsoft\\Windows\\CurrentVersion\\Uninstall\\{id}_is1")
}

/// True when this build was placed by the Inno installer (its ARP key exists),
/// as opposed to a portable ZIP copy. Portable copies should not touch the
/// installer-owned registry entries.
pub fn is_installed() -> bool {
    let hkcu = RegKey::predef(HKEY_CURRENT_USER);
    hkcu.open_subkey_with_flags(uninstall_subkey(), KEY_READ)
        .is_ok()
}

/// Set the ARP `DisplayVersion` to `version` if it differs. No-op for portable
/// copies (the key won't exist). HKCU, so no elevation needed.
///
/// `self_replace` swaps the exe in place without rerunning the installer, so
/// the version Inno wrote goes stale; call this on launch to keep it truthful.
/// The install dir / `UninstallString` are untouched, so the uninstaller keeps
/// working across self-updates.
pub fn refresh_arp_display_version(version: &str) -> io::Result<()> {
    let hkcu = RegKey::predef(HKEY_CURRENT_USER);
    let key = match hkcu.open_subkey_with_flags(uninstall_subkey(), KEY_READ | KEY_WRITE) {
        Ok(k) => k,
        Err(_) => return Ok(()), // portable / not installed
    };
    let current: Option<String> = key.get_value("DisplayVersion").ok();
    if current.as_deref() != Some(version) {
        key.set_value("DisplayVersion", &version.to_string())?;
    }
    Ok(())
}

/// Set the ARP `DisplayName` to the app's name if an older installer wrote another. No-op when
/// portable. An in-app update never reruns the installer, so this carries the rename.
pub fn refresh_arp_display_name(name: &str) -> io::Result<()> {
    let hkcu = RegKey::predef(HKEY_CURRENT_USER);
    let key = match hkcu.open_subkey_with_flags(uninstall_subkey(), KEY_READ | KEY_WRITE) {
        Ok(k) => k,
        Err(_) => return Ok(()),
    };
    let current: Option<String> = key.get_value("DisplayName").ok();
    if current.as_deref() != Some(name) {
        key.set_value("DisplayName", &name.to_string())?;
    }
    Ok(())
}

/// Move an older installer's "Rusty Backup (Win32)" Start-menu folder and shortcuts to the app's
/// name. Per-user locations only (the install is per-user); best effort, installed builds only.
pub fn rename_legacy_shortcuts() {
    if !is_installed() {
        return;
    }
    let (Some(appdata), Some(profile)) =
        (std::env::var_os("APPDATA"), std::env::var_os("USERPROFILE"))
    else {
        return;
    };
    let programs = std::path::Path::new(&appdata).join("Microsoft\\Windows\\Start Menu\\Programs");
    let desktop = std::path::Path::new(&profile).join("Desktop");
    for (from, to) in crate::os::windows_gui::legacy_shortcut_renames(&programs, &desktop) {
        if from.exists() && !to.exists() {
            let _ = std::fs::rename(&from, &to);
        }
    }
}
