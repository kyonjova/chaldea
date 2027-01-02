//! Built-in 24-bit TrueColor themes, cap styles, and preference persistence for `chaldea top`.
//!
//! Derived from `corona` (https://github.com/original-el8/corona)
//! Copyright 2026 Jason Cook
//! Licensed under the Apache License, Version 2.0 (see `THIRD_PARTY_LICENSES/APACHE-2.0.txt`).
//! Modified for `chaldea`: persisted preferences under `~/.config/chaldea/top_prefs.json` while
//! reading `~/.config/corona/prefs.json` as a fallback.

use std::env;
use std::fs;

pub type Rgb = (u8, u8, u8);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CapStyle {
    Round,
    Block,
}

impl CapStyle {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "round" | "powerline" => Some(Self::Round),
            "block" | "unicode" => Some(Self::Block),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Round => "round",
            Self::Block => "block",
        }
    }

    pub fn caps(self) -> (&'static str, &'static str) {
        match self {
            Self::Round => ("\u{e0b6}", "\u{e0b4}"),
            Self::Block => ("▐", "▌"),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Theme {
    pub name: &'static str,
    pub desc: &'static str,
    pub border: Rgb,
    pub sep: Rgb,
    pub muted: Rgb,
    pub subtext: Rgb,
    pub text: Rgb,
    pub specular: Rgb,
    pub track_bg: Rgb,
    pub pill_bg: Rgb,
    pub hero_bg: Rgb,
    pub idle_bar: Rgb,
    pub ok: Rgb,
    pub aqua: Rgb,
    pub cyan: Rgb,
    pub blue: Rgb,
    pub violet: Rgb,
    pub amber: Rgb,
    pub coral: Rgb,
    pub crimson: Rgb,
    pub brand: [Rgb; 4],
    pub silicon: [Rgb; 3],
    pub usage: [(f32, Rgb); 6],
    pub temp: [(f32, Rgb); 6],
}

pub const DEFAULT_THEME_NAME: &str = "amber";

pub const THEMES: &[Theme] = &[
    Theme {
        name: "amber",
        desc: "Avionics flight-deck charcoal with warm amber-gold, ivory & cool ice",
        border: (100, 90, 76),
        sep: (112, 100, 84),
        muted: (156, 144, 128),
        subtext: (204, 192, 174),
        text: (246, 238, 224),
        specular: (255, 250, 238),
        track_bg: (19, 17, 15),
        pill_bg: (36, 33, 28),
        hero_bg: (50, 45, 38),
        idle_bar: (80, 72, 62),
        ok: (124, 212, 226),
        aqua: (246, 192, 86),
        cyan: (110, 202, 238),
        blue: (132, 196, 240),
        violet: (232, 162, 114),
        amber: (248, 184, 62),
        coral: (242, 122, 92),
        crimson: (238, 78, 86),
        brand: [
            (248, 184, 62),
            (242, 152, 84),
            (246, 212, 136),
            (124, 212, 226),
        ],
        silicon: [(246, 212, 136), (248, 184, 62), (232, 162, 114)],
        usage: [
            (0.00, (124, 212, 226)),
            (0.35, (236, 206, 138)),
            (0.62, (248, 184, 62)),
            (0.80, (242, 128, 82)),
            (0.92, (240, 96, 90)),
            (1.00, (238, 68, 84)),
        ],
        temp: [
            (0.00, (110, 202, 238)),
            (0.35, (158, 216, 218)),
            (0.62, (236, 206, 138)),
            (0.76, (248, 184, 62)),
            (0.90, (242, 122, 92)),
            (1.00, (238, 68, 84)),
        ],
    },
    Theme {
        name: "midnight",
        desc: "Deep cobalt-slate glass with ice-cyan, violet & gold",
        border: (66, 84, 122),
        sep: (76, 94, 134),
        muted: (128, 146, 182),
        subtext: (176, 196, 230),
        text: (230, 244, 255),
        specular: (246, 252, 255),
        track_bg: (14, 19, 32),
        pill_bg: (25, 34, 56),
        hero_bg: (36, 49, 80),
        idle_bar: (58, 76, 114),
        ok: (94, 234, 212),
        aqua: (56, 217, 245),
        cyan: (56, 189, 248),
        blue: (108, 168, 255),
        violet: (167, 139, 250),
        amber: (251, 191, 36),
        coral: (251, 113, 133),
        crimson: (244, 63, 94),
        brand: [
            (96, 165, 250),
            (138, 148, 255),
            (174, 140, 252),
            (56, 217, 245),
        ],
        silicon: [(94, 234, 212), (56, 217, 245), (108, 168, 255)],
        usage: [
            (0.00, (94, 234, 212)),
            (0.32, (56, 200, 248)),
            (0.58, (118, 160, 255)),
            (0.76, (251, 191, 36)),
            (0.90, (251, 113, 133)),
            (1.00, (244, 63, 94)),
        ],
        temp: [
            (0.00, (56, 189, 248)),
            (0.35, (94, 234, 212)),
            (0.62, (168, 212, 255)),
            (0.76, (251, 191, 36)),
            (0.90, (251, 113, 133)),
            (1.00, (244, 63, 94)),
        ],
    },
    Theme {
        name: "obsidian",
        desc: "Neutral carbon-graphite glass with silver, ice-cyan & amber",
        border: (82, 88, 102),
        sep: (92, 98, 114),
        muted: (140, 148, 164),
        subtext: (188, 196, 210),
        text: (238, 242, 248),
        specular: (252, 254, 255),
        track_bg: (17, 19, 24),
        pill_bg: (31, 35, 43),
        hero_bg: (44, 49, 60),
        idle_bar: (70, 76, 90),
        ok: (94, 234, 212),
        aqua: (86, 216, 240),
        cyan: (96, 196, 248),
        blue: (128, 178, 255),
        violet: (180, 156, 252),
        amber: (250, 196, 68),
        coral: (250, 118, 136),
        crimson: (244, 68, 96),
        brand: [
            (128, 178, 255),
            (164, 164, 255),
            (192, 156, 252),
            (86, 216, 240),
        ],
        silicon: [(200, 214, 232), (128, 206, 244), (94, 234, 212)],
        usage: [
            (0.00, (108, 228, 214)),
            (0.35, (86, 202, 245)),
            (0.60, (148, 172, 255)),
            (0.78, (250, 196, 68)),
            (0.90, (250, 118, 136)),
            (1.00, (244, 68, 96)),
        ],
        temp: [
            (0.00, (96, 196, 248)),
            (0.35, (108, 228, 214)),
            (0.62, (192, 210, 232)),
            (0.76, (250, 196, 68)),
            (0.90, (250, 118, 136)),
            (1.00, (244, 68, 96)),
        ],
    },
    Theme {
        name: "tokyo",
        desc: "Tokyo Night violet-indigo glass with neon magenta, hyper-blue & teal",
        border: (86, 95, 137),
        sep: (98, 108, 152),
        muted: (138, 148, 194),
        subtext: (182, 192, 232),
        text: (212, 224, 255),
        specular: (244, 248, 255),
        track_bg: (22, 22, 34),
        pill_bg: (38, 42, 66),
        hero_bg: (56, 62, 96),
        idle_bar: (72, 80, 118),
        ok: (115, 218, 202),
        aqua: (125, 207, 255),
        cyan: (42, 195, 222),
        blue: (122, 162, 247),
        violet: (210, 130, 255),
        amber: (255, 158, 100),
        coral: (247, 118, 142),
        crimson: (255, 76, 120),
        brand: [
            (210, 130, 255),
            (187, 154, 247),
            (122, 162, 247),
            (115, 218, 202),
        ],
        silicon: [(115, 218, 202), (125, 207, 255), (210, 130, 255)],
        usage: [
            (0.00, (115, 218, 202)),
            (0.32, (125, 207, 255)),
            (0.58, (187, 154, 247)),
            (0.76, (255, 158, 100)),
            (0.90, (247, 118, 142)),
            (1.00, (255, 76, 120)),
        ],
        temp: [
            (0.00, (125, 207, 255)),
            (0.35, (115, 218, 202)),
            (0.62, (187, 154, 247)),
            (0.76, (255, 158, 100)),
            (0.90, (247, 118, 142)),
            (1.00, (255, 76, 120)),
        ],
    },
    Theme {
        name: "synthwave",
        desc: "Outrun plum-violet glass with hot neon magenta, laser cyan & sunset gold",
        border: (112, 72, 148),
        sep: (128, 84, 166),
        muted: (168, 132, 202),
        subtext: (212, 184, 238),
        text: (248, 234, 255),
        specular: (255, 248, 255),
        track_bg: (24, 14, 36),
        pill_bg: (44, 25, 66),
        hero_bg: (64, 36, 94),
        idle_bar: (86, 52, 120),
        ok: (0, 245, 212),
        aqua: (56, 238, 255),
        cyan: (0, 224, 255),
        blue: (142, 168, 255),
        violet: (255, 92, 214),
        amber: (255, 198, 56),
        coral: (255, 102, 146),
        crimson: (255, 46, 108),
        brand: [
            (255, 92, 214),
            (212, 116, 255),
            (56, 238, 255),
            (0, 245, 212),
        ],
        silicon: [(0, 245, 212), (56, 238, 255), (255, 92, 214)],
        usage: [
            (0.00, (0, 245, 212)),
            (0.32, (56, 238, 255)),
            (0.58, (255, 92, 214)),
            (0.76, (255, 198, 56)),
            (0.90, (255, 102, 146)),
            (1.00, (255, 46, 108)),
        ],
        temp: [
            (0.00, (56, 238, 255)),
            (0.35, (0, 245, 212)),
            (0.62, (212, 146, 255)),
            (0.76, (255, 198, 56)),
            (0.90, (255, 102, 146)),
            (1.00, (255, 46, 108)),
        ],
    },
    Theme {
        name: "jade",
        desc: "Deep emerald-pine glass with luminous jade, seafoam & warm gold",
        border: (56, 102, 92),
        sep: (68, 118, 106),
        muted: (118, 164, 152),
        subtext: (168, 212, 198),
        text: (228, 250, 242),
        specular: (244, 255, 250),
        track_bg: (11, 23, 21),
        pill_bg: (21, 41, 37),
        hero_bg: (31, 60, 54),
        idle_bar: (46, 82, 74),
        ok: (74, 238, 166),
        aqua: (94, 242, 212),
        cyan: (86, 216, 238),
        blue: (122, 214, 236),
        violet: (166, 238, 142),
        amber: (251, 196, 56),
        coral: (251, 126, 118),
        crimson: (244, 72, 94),
        brand: [
            (74, 238, 166),
            (94, 242, 212),
            (86, 216, 238),
            (166, 238, 142),
        ],
        silicon: [(166, 238, 142), (74, 238, 166), (94, 242, 212)],
        usage: [
            (0.00, (74, 238, 166)),
            (0.32, (94, 242, 212)),
            (0.58, (166, 238, 142)),
            (0.76, (251, 196, 56)),
            (0.90, (251, 126, 118)),
            (1.00, (244, 72, 94)),
        ],
        temp: [
            (0.00, (86, 216, 238)),
            (0.35, (94, 242, 212)),
            (0.62, (166, 238, 142)),
            (0.76, (251, 196, 56)),
            (0.90, (251, 126, 118)),
            (1.00, (244, 72, 94)),
        ],
    },
    Theme {
        name: "nord",
        desc: "Arctic polar-slate glass with frost cyan, glacier blue & aurora hues",
        border: (78, 88, 110),
        sep: (90, 102, 126),
        muted: (136, 150, 174),
        subtext: (184, 196, 216),
        text: (232, 236, 244),
        specular: (246, 249, 254),
        track_bg: (28, 33, 44),
        pill_bg: (42, 49, 64),
        hero_bg: (55, 64, 82),
        idle_bar: (74, 84, 106),
        ok: (143, 188, 187),
        aqua: (136, 192, 208),
        cyan: (129, 161, 193),
        blue: (129, 161, 193),
        violet: (180, 142, 173),
        amber: (235, 203, 139),
        coral: (208, 135, 112),
        crimson: (191, 97, 106),
        brand: [
            (129, 161, 193),
            (154, 152, 184),
            (180, 142, 173),
            (136, 192, 208),
        ],
        silicon: [(143, 188, 187), (136, 192, 208), (129, 161, 193)],
        usage: [
            (0.00, (143, 188, 187)),
            (0.32, (136, 192, 208)),
            (0.58, (129, 161, 193)),
            (0.76, (235, 203, 139)),
            (0.90, (208, 135, 112)),
            (1.00, (191, 97, 106)),
        ],
        temp: [
            (0.00, (136, 192, 208)),
            (0.35, (143, 188, 187)),
            (0.62, (182, 194, 212)),
            (0.76, (235, 203, 139)),
            (0.90, (208, 135, 112)),
            (1.00, (191, 97, 106)),
        ],
    },
    Theme {
        name: "catppuccin",
        desc: "Catppuccin Mocha velvet glass with sapphire, lavender, mauve & peach",
        border: (90, 94, 118),
        sep: (102, 108, 134),
        muted: (150, 156, 184),
        subtext: (190, 198, 226),
        text: (208, 218, 246),
        specular: (242, 246, 255),
        track_bg: (22, 22, 35),
        pill_bg: (38, 39, 58),
        hero_bg: (52, 54, 78),
        idle_bar: (74, 78, 100),
        ok: (148, 226, 213),
        aqua: (137, 220, 235),
        cyan: (116, 199, 236),
        blue: (137, 180, 250),
        violet: (203, 166, 247),
        amber: (249, 226, 175),
        coral: (250, 179, 135),
        crimson: (243, 139, 168),
        brand: [
            (137, 180, 250),
            (180, 190, 254),
            (203, 166, 247),
            (137, 220, 235),
        ],
        silicon: [(148, 226, 213), (137, 220, 235), (137, 180, 250)],
        usage: [
            (0.00, (148, 226, 213)),
            (0.32, (116, 199, 236)),
            (0.58, (180, 190, 254)),
            (0.76, (249, 226, 175)),
            (0.90, (250, 179, 135)),
            (1.00, (243, 139, 168)),
        ],
        temp: [
            (0.00, (116, 199, 236)),
            (0.35, (148, 226, 213)),
            (0.62, (186, 194, 222)),
            (0.76, (249, 226, 175)),
            (0.90, (250, 179, 135)),
            (1.00, (243, 139, 168)),
        ],
    },
    Theme {
        name: "cyberpunk",
        desc: "Night City OLED-black glass with cyber yellow, neon pink, cyan & acid green",
        border: (74, 78, 96),
        sep: (88, 92, 114),
        muted: (138, 144, 168),
        subtext: (196, 202, 220),
        text: (246, 248, 255),
        specular: (255, 255, 240),
        track_bg: (9, 9, 13),
        pill_bg: (18, 19, 25),
        hero_bg: (28, 30, 40),
        idle_bar: (56, 60, 76),
        ok: (0, 255, 159),
        aqua: (5, 217, 232),
        cyan: (0, 240, 255),
        blue: (64, 196, 255),
        violet: (255, 42, 109),
        amber: (252, 238, 10),
        coral: (255, 107, 53),
        crimson: (255, 32, 78),
        brand: [(252, 238, 10), (255, 42, 109), (5, 217, 232), (0, 255, 159)],
        silicon: [(0, 255, 159), (5, 217, 232), (252, 238, 10)],
        usage: [
            (0.00, (0, 255, 159)),
            (0.30, (5, 217, 232)),
            (0.58, (252, 238, 10)),
            (0.78, (255, 107, 53)),
            (0.90, (255, 42, 109)),
            (1.00, (255, 32, 78)),
        ],
        temp: [
            (0.00, (5, 217, 232)),
            (0.35, (0, 255, 159)),
            (0.60, (252, 238, 10)),
            (0.78, (255, 107, 53)),
            (0.90, (255, 42, 109)),
            (1.00, (255, 32, 78)),
        ],
    },
];

pub fn find_theme(name: &str) -> Option<&'static Theme> {
    let key = name.trim().to_ascii_lowercase();
    THEMES.iter().find(|t| t.name == key)
}

pub fn next_theme_name(current: &str) -> &'static str {
    let idx = THEMES
        .iter()
        .position(|t| t.name.eq_ignore_ascii_case(current))
        .unwrap_or(0);
    THEMES[(idx + 1) % THEMES.len()].name
}

pub fn lerp_rgb(a: Rgb, b: Rgb, t: f32) -> Rgb {
    let t = t.clamp(0.0, 1.0);
    let mix = |x: u8, y: u8| -> u8 {
        ((x as f32) + ((y as f32) - (x as f32)) * t)
            .round()
            .clamp(0.0, 255.0) as u8
    };
    (mix(a.0, b.0), mix(a.1, b.1), mix(a.2, b.2))
}

pub fn sample_gradient(stops: &[(f32, Rgb)], t: f32) -> Rgb {
    let t = t.clamp(0.0, 1.0);
    for w in stops.windows(2) {
        let (t0, c0) = w[0];
        let (t1, c1) = w[1];
        if t <= t1 {
            let span = t1 - t0;
            let local = if span <= 0.0 { 0.0 } else { (t - t0) / span };
            return lerp_rgb(c0, c1, local);
        }
    }
    stops.last().map(|s| s.1).unwrap_or((255, 255, 255))
}

pub fn temp_color(theme: &Theme, temp_c: f32) -> Rgb {
    let t = ((temp_c - 32.0) / 56.0).clamp(0.0, 1.0);
    sample_gradient(&theme.temp, t)
}

use crate::util::home_dir_opt as home_dir;

fn read_pref_value(key: &str) -> Option<serde_json::Value> {
    let home = home_dir()?;
    let candidates = [
        home.join(".config/chaldea/top_prefs.json"),
        home.join(".config/corona/prefs.json"),
    ];
    for path in candidates {
        if let Ok(text) = fs::read_to_string(path)
            && let Ok(val) = serde_json::from_str::<serde_json::Value>(&text)
            && let Some(v) = val.get(key)
        {
            return Some(v.clone());
        }
    }
    None
}

fn read_pref(key: &str) -> Option<String> {
    read_pref_value(key).and_then(|v| v.as_str().map(str::to_owned))
}

fn parse_bool_pref(raw: &str) -> Option<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
}

pub fn resolve_logs_wrap() -> bool {
    if let Ok(v) = env::var("CHALDEA_LOGS_WRAP")
        && let Some(b) = parse_bool_pref(&v)
    {
        return b;
    }
    if let Some(val) = read_pref_value("logs_wrap") {
        if let Some(b) = val.as_bool() {
            return b;
        }
        if let Some(s) = val.as_str()
            && let Some(b) = parse_bool_pref(s)
        {
            return b;
        }
    }
    true
}

pub fn resolve_theme(explicit: Option<&str>) -> &'static Theme {
    if let Some(name) = explicit
        && let Some(t) = find_theme(name)
    {
        return t;
    }
    for var in ["CHALDEA_THEME", "CORONA_THEME"] {
        if let Ok(v) = env::var(var)
            && let Some(t) = find_theme(&v)
        {
            return t;
        }
    }
    if let Some(v) = read_pref("theme")
        && let Some(t) = find_theme(&v)
    {
        return t;
    }
    find_theme(DEFAULT_THEME_NAME).unwrap_or(&THEMES[0])
}

pub fn resolve_caps(explicit: Option<&str>) -> CapStyle {
    if let Some(s) = explicit
        && let Some(c) = CapStyle::parse(s)
    {
        return c;
    }
    for var in ["CHALDEA_CAPS", "CORONA_CAPS"] {
        if let Ok(v) = env::var(var)
            && let Some(c) = CapStyle::parse(&v)
        {
            return c;
        }
    }
    if let Some(v) = read_pref("caps")
        && let Some(c) = CapStyle::parse(&v)
    {
        return c;
    }
    CapStyle::Round
}

pub fn persist_prefs(theme_name: &str, caps: CapStyle, logs_wrap: bool) {
    if cfg!(test) {
        return;
    }
    if let Some(home) = home_dir() {
        let dir = home.join(".config/chaldea");
        let body = format!(
            "{{\n  \"theme\": \"{theme_name}\",\n  \"caps\": \"{}\",\n  \"logs_wrap\": {logs_wrap}\n}}\n",
            caps.name()
        );
        let _ =
            crate::config::write_atomic_bytes_0600(&dir.join("top_prefs.json"), body.as_bytes());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cap_style_and_theme_lookup_cover_all_builtin_themes() {
        assert_eq!(CapStyle::parse("round"), Some(CapStyle::Round));
        assert_eq!(CapStyle::parse("POWERLINE"), Some(CapStyle::Round));
        assert_eq!(CapStyle::parse("block"), Some(CapStyle::Block));
        assert_eq!(CapStyle::parse("unicode"), Some(CapStyle::Block));
        assert_eq!(CapStyle::parse("unknown"), None);
        assert_eq!(CapStyle::Round.name(), "round");
        assert_eq!(CapStyle::Block.name(), "block");
        assert_ne!(CapStyle::Round.caps(), CapStyle::Block.caps());
        assert_eq!(parse_bool_pref("true"), Some(true));
        assert_eq!(parse_bool_pref("1"), Some(true));
        assert_eq!(parse_bool_pref("on"), Some(true));
        assert_eq!(parse_bool_pref("false"), Some(false));
        assert_eq!(parse_bool_pref("0"), Some(false));
        assert_eq!(parse_bool_pref("off"), Some(false));
        assert_eq!(parse_bool_pref("maybe"), None);

        assert_eq!(THEMES.len(), 9);
        for theme in THEMES {
            assert_eq!(find_theme(theme.name).map(|t| t.name), Some(theme.name));
            assert_eq!(
                find_theme(&theme.name.to_uppercase()).map(|t| t.name),
                Some(theme.name)
            );
            // Gradient sampling must stay bounded across out-of-range temperatures.
            let cold = temp_color(theme, -10.0);
            let hot = temp_color(theme, 150.0);
            assert_eq!(cold, theme.temp[0].1);
            assert_eq!(hot, theme.temp[theme.temp.len() - 1].1);
        }
        assert!(find_theme("nonexistent-theme").is_none());
        assert_eq!(resolve_theme(Some("nord")).name, "nord");
    }
}
