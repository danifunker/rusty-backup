//! Small helpers every screen uses: wide strings, controls with their AutomationId, the UI font.

use std::cell::RefCell;

use windows::core::{w, PCWSTR};
use windows::Win32::Foundation::{HWND, LPARAM, WPARAM};
use windows::Win32::Graphics::Gdi::{CreateFontIndirectW, DeleteObject, HFONT, HGDIOBJ};
use windows::Win32::System::Com::{CoCreateInstance, CLSCTX_INPROC_SERVER};
use windows::Win32::System::LibraryLoader::GetModuleHandleW;
use windows::Win32::UI::Accessibility::{
    AutomationId_Property_GUID, CLSID_AccPropServices, IAccPropServices,
};
use windows::Win32::UI::HiDpi::{GetDpiForWindow, SystemParametersInfoForDpi};
use windows::Win32::UI::Input::KeyboardAndMouse::{EnableWindow, IsWindowEnabled};
use windows::Win32::UI::WindowsAndMessaging::{
    CreateWindowExW, GetWindowLongPtrW, GetWindowTextLengthW, GetWindowTextW, SendMessageW,
    SetWindowTextW, ShowWindow, BS_AUTOCHECKBOX, BS_PUSHBUTTON, CHILDID_SELF, ES_AUTOHSCROLL,
    GWL_STYLE, HMENU, NONCLIENTMETRICSW, OBJID_CLIENT, SPI_GETNONCLIENTMETRICS, SW_HIDE, SW_SHOW,
    WINDOW_EX_STYLE, WINDOW_STYLE, WM_SETFONT, WS_CHILD, WS_EX_CLIENTEDGE, WS_TABSTOP, WS_VISIBLE,
};

/// `s` as a NUL-terminated UTF-16 string.
pub fn wide(s: &str) -> Vec<u16> {
    s.encode_utf16().chain(Some(0)).collect()
}

/// Text from a volume can hold NUL, which would end a wide string early: drop it.
pub fn plain(s: &str) -> String {
    s.replace('\0', "")
}

/// `s` for a menu entry, a button or a Task Dialog button, where a single `&` is not drawn.
pub fn caption(s: &str) -> Vec<u16> {
    wide(&plain(s).replace('&', "&&"))
}

/// `SS_NOPREFIX`: a label draws `&` as it stands, so `R&D.img` is not shown as `RD.img`.
const NO_PREFIX: u32 = 0x80;

thread_local! {
    static SVC: RefCell<Option<IAccPropServices>> = const { RefCell::new(None) };
}

/// Let the COM objects go while COM still runs.
pub fn release_com() {
    SVC.with(|s| s.take());
}

/// Set the UIA AutomationId of `hwnd` to the controller id, so drivers find it by id (Gate 0).
pub fn set_automation_id(hwnd: HWND, id: &str) {
    if id.is_empty() {
        return;
    }
    SVC.with(|svc| {
        let mut svc = svc.borrow_mut();
        if svc.is_none() {
            // SAFETY: COM is initialised on this (the UI) thread in main.
            *svc = unsafe { CoCreateInstance(&CLSID_AccPropServices, None, CLSCTX_INPROC_SERVER) }
                .ok();
        }
        if let Some(s) = svc.as_ref() {
            let text = wide(id);
            // SAFETY: `text` outlives the call; the window is ours.
            let _ = unsafe {
                s.SetHwndPropStr(
                    hwnd,
                    OBJID_CLIENT.0 as u32,
                    CHILDID_SELF,
                    AutomationId_Property_GUID,
                    PCWSTR(text.as_ptr()),
                )
            };
        }
    });
}

/// Create a child control of `class`; `id` is its controller id (empty for decoration).
pub fn child(
    parent: HWND,
    class: PCWSTR,
    text: &str,
    style: WINDOW_STYLE,
    ex: WINDOW_EX_STYLE,
    id: &str,
) -> HWND {
    let text = wide(&plain(text));
    // SAFETY: the class names are system classes or ours; `text` outlives the call.
    let hwnd = unsafe {
        let inst = GetModuleHandleW(None).ok();
        CreateWindowExW(
            ex,
            class,
            PCWSTR(text.as_ptr()),
            WS_CHILD | WS_VISIBLE | style,
            0,
            0,
            0,
            0,
            Some(parent),
            Some(HMENU(std::ptr::null_mut())),
            inst.map(|i| i.into()),
            None,
        )
    }
    .expect("a child control");
    crate::theme::control(hwnd);
    set_automation_id(hwnd, id);
    set_font(hwnd, font_for(parent));
    hwnd
}

pub fn button(parent: HWND, text: &str, id: &str) -> HWND {
    child(
        parent,
        w!("BUTTON"),
        text,
        WINDOW_STYLE((BS_PUSHBUTTON as u32) | WS_TABSTOP.0),
        WINDOW_EX_STYLE(0),
        id,
    )
}

pub fn checkbox(parent: HWND, text: &str, id: &str) -> HWND {
    child(
        parent,
        w!("BUTTON"),
        text,
        WINDOW_STYLE((BS_AUTOCHECKBOX as u32) | WS_TABSTOP.0),
        WINDOW_EX_STYLE(0),
        id,
    )
}

pub fn label(parent: HWND, text: &str) -> HWND {
    child(
        parent,
        w!("STATIC"),
        text,
        WINDOW_STYLE(NO_PREFIX),
        WINDOW_EX_STYLE(0),
        "",
    )
}

/// A one-line label for a file path: a path too long to fit loses its middle, not its end.
pub fn path_label(parent: HWND, text: &str) -> HWND {
    // SS_PATHELLIPSIS: a path has no spaces to wrap at, so a wrapping label would hide it.
    child(
        parent,
        w!("STATIC"),
        text,
        WINDOW_STYLE(0x8000 | NO_PREFIX),
        WINDOW_EX_STYLE(0),
        "",
    )
}

/// A one-line label in a row of fields, centred on the row's height like the fields beside it.
pub fn cell_label(parent: HWND, text: &str) -> HWND {
    // SS_CENTERIMAGE (0x200) centres one line vertically; SS_ENDELLIPSIS (0x4000) cuts what overflows.
    child(
        parent,
        w!("STATIC"),
        text,
        WINDOW_STYLE(0x4200 | NO_PREFIX),
        WINDOW_EX_STYLE(0),
        "",
    )
}

/// A label that reports clicks (`SS_NOTIFY`), centred on its row: a path crumb.
pub fn link_label(parent: HWND, text: &str) -> HWND {
    // SS_NOTIFY (0x100) sends STN_CLICKED, which is BN_CLICKED's code; SS_CENTERIMAGE centres it.
    child(
        parent,
        w!("STATIC"),
        text,
        WINDOW_STYLE(0x300 | NO_PREFIX),
        WINDOW_EX_STYLE(0),
        "",
    )
}

/// How wide `hwnd`'s text is in its own font, in DIPs.
pub fn text_dips(hwnd: HWND) -> i32 {
    let w = wide(&text(hwnd));
    let n = w.len().saturating_sub(1);
    // SAFETY: a screen DC borrowed for one measurement and released; the font is the control's.
    unsafe {
        let dpi = GetDpiForWindow(hwnd).max(96) as i32;
        let dc = windows::Win32::Graphics::Gdi::GetDC(Some(hwnd));
        let font = SendMessageW(
            hwnd,
            windows::Win32::UI::WindowsAndMessaging::WM_GETFONT,
            None,
            None,
        );
        let old = windows::Win32::Graphics::Gdi::SelectObject(dc, HGDIOBJ(font.0 as _));
        let mut size = windows::Win32::Foundation::SIZE::default();
        let _ = windows::Win32::Graphics::Gdi::GetTextExtentPoint32W(dc, &w[..n], &mut size);
        windows::Win32::Graphics::Gdi::SelectObject(dc, old);
        windows::Win32::Graphics::Gdi::ReleaseDC(Some(hwnd), dc);
        (size.cx * 96 + dpi - 1) / dpi
    }
}

pub fn edit(parent: HWND, id: &str) -> HWND {
    child(
        parent,
        w!("EDIT"),
        "",
        WINDOW_STYLE(ES_AUTOHSCROLL as u32 | WS_TABSTOP.0),
        WS_EX_CLIENTEDGE,
        id,
    )
}

/// The window's text, or empty.
pub fn text(hwnd: HWND) -> String {
    // SAFETY: plain reads of a window we own.
    unsafe {
        let n = GetWindowTextLengthW(hwnd);
        let mut buf = vec![0u16; n as usize + 1];
        let got = GetWindowTextW(hwnd, &mut buf);
        String::from_utf16_lossy(&buf[..got.max(0) as usize])
    }
}

/// Set the text only when it changed: a set resets the caret and fires `EN_CHANGE`.
pub fn set_text(hwnd: HWND, value: &str) {
    let value = plain(value);
    if text(hwnd) != value {
        let w = wide(&value);
        // SAFETY: `w` outlives the call.
        let _ = unsafe { SetWindowTextW(hwnd, PCWSTR(w.as_ptr())) };
    }
}

/// Set a button's text to a name or path, whose `&` is drawn as it stands.
pub fn set_caption(hwnd: HWND, value: &str) {
    set_text(hwnd, &value.replace('&', "&&"));
}

/// A typed number as the controller should judge it: too many digits read as the largest value,
/// anything else not a number as 0, so `validate` refuses it rather than the shell dropping it.
pub fn typed_number(text: &str) -> u32 {
    let t = text.trim();
    t.parse()
        .unwrap_or(if !t.is_empty() && t.bytes().all(|b| b.is_ascii_digit()) {
            u32::MAX
        } else {
            0
        })
}

/// `h` has the keyboard focus: a field being typed in keeps the user's text.
pub fn focused(h: HWND) -> bool {
    // SAFETY: a plain focus query.
    unsafe { windows::Win32::UI::Input::KeyboardAndMouse::GetFocus() == h }
}

pub fn enabled(h: HWND) -> bool {
    // SAFETY: a plain query of our own control.
    unsafe { windows::Win32::UI::Input::KeyboardAndMouse::IsWindowEnabled(h).as_bool() }
}

/// Give `h` the focus; for a radio button its group's chosen one, since Windows clicks an
/// automatic radio button that gets the focus, which would change the choice.
pub fn focus_field(root: HWND, h: HWND) {
    use windows::Win32::UI::Input::KeyboardAndMouse::SetFocus;
    use windows::Win32::UI::WindowsAndMessaging::{
        GetNextDlgGroupItem, BM_GETCHECK, DLGC_RADIOBUTTON, WM_GETDLGCODE,
    };
    // SAFETY: plain queries and focus calls on our own controls.
    unsafe {
        let radio = |h: HWND| {
            let code = SendMessageW(h, WM_GETDLGCODE, None, None).0 as u32;
            code & DLGC_RADIOBUTTON != 0
        };
        let chosen = |h: HWND| SendMessageW(h, BM_GETCHECK, None, None).0 == 1;
        let mut to = h;
        // The group comes round to `h` again; the count only guards against one that does not.
        for _ in 0..64 {
            if !radio(to) || chosen(to) {
                let _ = SetFocus(Some(to));
                return;
            }
            match GetNextDlgGroupItem(root, Some(to), false) {
                Ok(next) if next != h => to = next,
                _ => return,
            }
        }
    }
}

/// `h` is a read-only text box of several lines (the log, a report, a preview).
pub fn is_report(h: HWND) -> bool {
    use windows::Win32::UI::WindowsAndMessaging::{
        GetClassNameW, GetWindowLongW, ES_MULTILINE, ES_READONLY, GWL_STYLE,
    };
    let mut name = [0u16; 8];
    // SAFETY: plain queries; the buffer is a local.
    let (n, style) = unsafe {
        (
            GetClassNameW(h, &mut name) as usize,
            GetWindowLongW(h, GWL_STYLE),
        )
    };
    let both = ES_MULTILINE | ES_READONLY;
    String::from_utf16_lossy(&name[..n]) == "Edit" && style & both == both
}

/// The control's own visible flag: `IsWindowVisible` is false for every child of a hidden parent.
pub fn shown(hwnd: HWND) -> bool {
    // SAFETY: a plain read of the window's style.
    let style = unsafe { GetWindowLongPtrW(hwnd, GWL_STYLE) } as u32;
    style & WS_VISIBLE.0 != 0
}

pub fn set_visible(hwnd: HWND, on: bool) {
    // SAFETY: plain window calls.
    unsafe {
        if shown(hwnd) != on {
            let _ = ShowWindow(hwnd, if on { SW_SHOW } else { SW_HIDE });
        }
    }
}

/// Place a control at `r` in its parent's client area.
pub fn move_to(hwnd: HWND, r: crate::layout::Rect) {
    use windows::Win32::Foundation::{POINT, RECT};
    use windows::Win32::Graphics::Gdi::ScreenToClient;
    use windows::Win32::UI::WindowsAndMessaging::{
        GetParent, GetWindowRect, SetWindowPos, SWP_NOACTIVATE, SWP_NOCOPYBITS, SWP_NOZORDER,
    };
    // SAFETY: reading and moving our own control.
    unsafe {
        let mut now = RECT::default();
        if GetWindowRect(hwnd, &mut now).is_ok() {
            let mut at = POINT {
                x: now.left,
                y: now.top,
            };
            if let Ok(parent) = GetParent(hwnd) {
                let _ = ScreenToClient(parent, &mut at);
            }
            let same = at.x == r.x
                && at.y == r.y
                && now.right - now.left == r.w
                && now.bottom - now.top == r.h;
            if same {
                return;
            }
        }
        // NOCOPYBITS: a moved control repaints rather than carrying its old pixels along.
        let _ = SetWindowPos(
            hwnd,
            None,
            r.x,
            r.y,
            r.w,
            r.h,
            SWP_NOZORDER | SWP_NOACTIVATE | SWP_NOCOPYBITS,
        );
    }
}

pub fn set_enabled(hwnd: HWND, on: bool) {
    // SAFETY: plain window calls.
    unsafe {
        if IsWindowEnabled(hwnd).as_bool() != on {
            let _ = EnableWindow(hwnd, on);
        }
    }
}

thread_local! {
    /// The message font at each DPI it was asked for; fonts live as long as the process.
    static FONTS: RefCell<Vec<(u32, isize)>> = const { RefCell::new(Vec::new()) };
}

/// The system's message font at `hwnd`'s DPI (Segoe UI 9 pt at 100%).
pub fn font_for(hwnd: HWND) -> HFONT {
    // SAFETY: a plain query of a window we own.
    let dpi = unsafe { GetDpiForWindow(hwnd) }.max(96);
    font_at(dpi)
}

pub fn font_at(dpi: u32) -> HFONT {
    cached_font(dpi, false)
}

/// Consolas at the message font's size, for hex dumps and file previews.
pub fn mono_font_at(dpi: u32) -> HFONT {
    cached_font(dpi, true)
}

fn cached_font(dpi: u32, mono: bool) -> HFONT {
    // The top bit of the cache key marks the monospace font.
    let key = dpi | (u32::from(mono) << 31);
    FONTS.with(|f| {
        if let Some((_, h)) = f.borrow().iter().find(|(d, _)| *d == key) {
            return HFONT(*h as _);
        }
        let mut m = NONCLIENTMETRICSW {
            cbSize: std::mem::size_of::<NONCLIENTMETRICSW>() as u32,
            ..Default::default()
        };
        // SAFETY: `m` is sized for the call.
        let font = unsafe {
            let _ = SystemParametersInfoForDpi(
                SPI_GETNONCLIENTMETRICS.0,
                m.cbSize,
                Some(&mut m as *mut _ as *mut _),
                0,
                dpi,
            );
            if mono {
                let face = wide("Consolas");
                m.lfMessageFont.lfFaceName = [0; 32];
                m.lfMessageFont.lfFaceName[..face.len()].copy_from_slice(&face);
            }
            CreateFontIndirectW(&m.lfMessageFont)
        };
        f.borrow_mut().push((key, font.0 as isize));
        font
    })
}

/// The Windows 10 / 11 icon font at `px` pixels, or `None` where it is not installed (Windows 7 / 8).
pub fn icon_font(px: i32) -> Option<HFONT> {
    use windows::Win32::Graphics::Gdi::{
        GetDC, GetTextFaceW, ReleaseDC, SelectObject, FW_NORMAL, LOGFONTW,
    };
    ["Segoe Fluent Icons", "Segoe MDL2 Assets"]
        .iter()
        .find_map(|name| {
            let face = wide(name);
            let mut lf = LOGFONTW {
                lfHeight: -px,
                lfWeight: FW_NORMAL.0 as i32,
                ..Default::default()
            };
            lf.lfFaceName[..face.len()].copy_from_slice(&face);
            // SAFETY: a font is created, then selected into the screen DC only to read back its face.
            unsafe {
                let font = CreateFontIndirectW(&lf);
                let dc = GetDC(None);
                let old = SelectObject(dc, HGDIOBJ(font.0));
                let mut got = [0u16; 32];
                let n = GetTextFaceW(dc, Some(&mut got)) as usize;
                SelectObject(dc, old);
                ReleaseDC(None, dc);
                let matched = n > 1 && got[..n - 1] == face[..face.len() - 1];
                if matched {
                    Some(font)
                } else {
                    let _ = DeleteObject(HGDIOBJ(font.0));
                    None
                }
            }
        })
}

pub fn set_font(hwnd: HWND, font: HFONT) {
    // SAFETY: WM_SETFONT takes the font handle; the font outlives the control.
    unsafe {
        SendMessageW(
            hwnd,
            WM_SETFONT,
            Some(WPARAM(font.0 as usize)),
            Some(LPARAM(1)),
        );
    }
}

/// Give `root`'s controls the fonts of `dpi`, a monospace one staying monospace.
pub fn refont(root: HWND, dpi: u32) {
    unsafe extern "system" fn one(h: HWND, dpi: LPARAM) -> windows::core::BOOL {
        // SAFETY: a plain query of one of our controls.
        let now = unsafe {
            SendMessageW(
                h,
                windows::Win32::UI::WindowsAndMessaging::WM_GETFONT,
                None,
                None,
            )
        };
        let mono = FONTS.with(|f| {
            let fonts = f.borrow();
            fonts.iter().any(|(k, f)| *f == now.0 && k >> 31 == 1)
        });
        set_font(h, cached_font(dpi.0 as u32, mono));
        true.into()
    }
    // SAFETY: walking our own window's controls.
    unsafe {
        let _ = windows::Win32::UI::WindowsAndMessaging::EnumChildWindows(
            Some(root),
            Some(one),
            LPARAM(dpi as isize),
        );
    }
}

/// Free the fonts at exit.
pub fn free_fonts() {
    FONTS.with(|f| {
        for (_, h) in f.borrow_mut().drain(..) {
            // SAFETY: each font was created here and no control uses it once the window is gone.
            let _ = unsafe { DeleteObject(HGDIOBJ(h as _)) };
        }
    });
}
