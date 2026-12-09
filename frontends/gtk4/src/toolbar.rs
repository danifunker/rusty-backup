//! The screens' icon toolbar (D9 in docs/native_frontends_plan.md): one pressed at a time, Commander last.
//!
//! The order, titles and icon names are the controller's (`AppTab::ALL`, `label()`, `icon()`). The
//! icons are the PNGs the Win32 and AppKit shells ship, a light and a dark set swapped with the theme.

use std::rc::Rc;

use adw::prelude::*;
use gtk::{gdk, glib};
use rusty_backup::controller::app::{ids, labels, AppTab};

/// The 32 px icon `name` in the set for a light or a dark theme.
fn icon_png(name: &str, dark: bool) -> &'static [u8] {
    macro_rules! set {
        ($($name:literal),*) => {
            match (name, dark) {
                $(
                    ($name, false) => include_bytes!(concat!("../../../assets/icons/toolbar/png/", $name, "-32.png")),
                    ($name, true) => include_bytes!(concat!("../../../assets/icons/toolbar/png-dark/", $name, "-32.png")),
                )*
                _ => &[],
            }
        };
    }
    set!(
        "backup",
        "restore",
        "build",
        "inspect",
        "convert",
        "disc",
        "archive",
        "commander"
    )
}

fn texture(name: &str, dark: bool) -> Option<gdk::Texture> {
    gdk::Texture::from_bytes(&glib::Bytes::from_static(icon_png(name, dark))).ok()
}

/// An icon over its label, as a flat button that keeps the keyboard where it was.
fn content(label: &str, icon: &str) -> (gtk::Box, gtk::Image) {
    let image = gtk::Image::builder().pixel_size(32).build();
    let caption = gtk::Label::new(Some(label));
    let body = gtk::Box::new(gtk::Orientation::Vertical, 2);
    body.append(&image);
    body.append(&caption);
    image.set_widget_name(icon);
    (body, image)
}

pub struct Toolbar {
    root: gtk::Box,
    screens: Vec<(AppTab, gtk::ToggleButton)>,
}

impl Toolbar {
    /// `pick` runs when the user presses a screen's button, `commander` for the Commander one.
    pub fn build(pick: Rc<dyn Fn(AppTab)>, commander: Rc<dyn Fn()>) -> Toolbar {
        let root = gtk::Box::new(gtk::Orientation::Horizontal, 2);
        root.set_widget_name("app.screens");
        root.set_accessible_role(gtk::AccessibleRole::Toolbar);
        root.update_property(&[gtk::accessible::Property::Label("Screens")]);
        let mut images = Vec::new();
        let mut screens = Vec::new();
        let mut group: Option<gtk::ToggleButton> = None;
        for tab in AppTab::ALL {
            let (body, image) = content(tab.label(), tab.icon());
            let button = gtk::ToggleButton::builder().child(&body).build();
            button.update_property(&[gtk::accessible::Property::Label(tab.label())]);
            button.add_css_class("flat");
            button.set_focus_on_click(false);
            button.set_group(group.as_ref());
            group.get_or_insert_with(|| button.clone());
            let pick = pick.clone();
            // A group's toggles fire for the button turned off too: only the one turned on counts.
            button.connect_toggled(move |b| {
                if b.is_active() {
                    pick(tab);
                }
            });
            root.append(&button);
            images.push((image, tab.icon()));
            screens.push((tab, button));
        }
        root.append(&gtk::Separator::new(gtk::Orientation::Vertical));
        let (body, image) = content("Commander", "commander");
        let open = gtk::Button::builder().child(&body).build();
        open.add_css_class("flat");
        open.set_focus_on_click(false);
        open.set_widget_name(ids::COMMANDER);
        open.update_property(&[gtk::accessible::Property::Label(labels::COMMANDER)]);
        open.connect_clicked(move |_| commander());
        root.append(&open);
        images.push((image, "commander"));

        let paint = move |dark: bool| {
            for (image, name) in &images {
                image.set_paintable(texture(name, dark).as_ref());
            }
        };
        let style = adw::StyleManager::default();
        paint(style.is_dark());
        style.connect_dark_notify(move |s| paint(s.is_dark()));
        Toolbar { root, screens }
    }

    pub fn root(&self) -> &gtk::Box {
        &self.root
    }

    /// Press `tab`'s button; run it inside the app's sync guard, as it fires `toggled`.
    pub fn show(&self, tab: AppTab) {
        for (t, button) in &self.screens {
            if *t == tab && !button.is_active() {
                button.set_active(true);
            }
        }
    }
}
