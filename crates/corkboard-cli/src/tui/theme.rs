//! Themes for the swarm monitor.
//!
//! Views never pick a color. They tag what they draw with a [`Role`], and
//! [`Theme::apply`] turns the tags in a finished frame into the theme's colors.
//! Themes are base16 schemes, with an optional `roles` section to override what
//! a role looks like.

use std::path::Path;

use ratatui::buffer::Buffer;
use ratatui::style::Color;

macro_rules! roles {
    ($($role:ident => $name:literal,)*) => {
        /// What a piece of the screen means.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum Role { $($role,)* }

        /// Every role with its name in theme files, in discriminant order.
        const ROLES: &[(Role, &str)] = &[$((Role::$role, $name),)*];
    };
}

roles! {
    Background => "background",
    Text => "text",
    Muted => "muted",
    Border => "border",
    Title => "title",
    Accent => "accent",
    Selection => "selection",
    Key => "key",
    Agent => "agent",
    Thread => "thread",
    Waking => "waking",
    Working => "working",
    Failed => "failed",
    Idle => "idle",
    Active => "active",
    Done => "done",
    Error => "error",
    Finding => "finding",
    Question => "question",
    Update => "update",
    Prompt => "prompt",
    Thinking => "thinking",
    Tool => "tool",
    ToolResult => "tool_result",
}

/// A role is carried through ratatui as an indexed color until
/// [`Theme::apply`] resolves it. Views must not use indexed colors otherwise.
impl From<Role> for Color {
    fn from(role: Role) -> Self {
        Color::Indexed(role as u8)
    }
}

const BUILT_IN: &[(&str, &str)] = &[
    (
        "catppuccin-latte",
        include_str!("../../themes/catppuccin-latte.yaml"),
    ),
    (
        "catppuccin-mocha",
        include_str!("../../themes/catppuccin-mocha.yaml"),
    ),
    ("dracula", include_str!("../../themes/dracula.yaml")),
    (
        "gruvbox-dark",
        include_str!("../../themes/gruvbox-dark.yaml"),
    ),
    ("nord", include_str!("../../themes/nord.yaml")),
    ("one-dark", include_str!("../../themes/one-dark.yaml")),
    ("rose-pine", include_str!("../../themes/rose-pine.yaml")),
    (
        "solarized-dark",
        include_str!("../../themes/solarized-dark.yaml"),
    ),
    (
        "solarized-light",
        include_str!("../../themes/solarized-light.yaml"),
    ),
    ("tokyo-night", include_str!("../../themes/tokyo-night.yaml")),
];

/// Name of the theme that uses the terminal's own 16 colors.
pub const TERMINAL: &str = "terminal";

type Rgb = [u8; 3];

/// A color for every role.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Theme {
    pub name: String,
    colors: [Color; ROLES.len()],
}

impl Theme {
    /// The terminal's own colors.
    pub fn terminal() -> Self {
        Self::new(TERMINAL, |role| match role {
            Role::Muted
            | Role::Border
            | Role::Idle
            | Role::Done
            | Role::Update
            | Role::Thinking
            | Role::ToolResult => Color::DarkGray,
            Role::Accent => Color::Cyan,
            Role::Waking => Color::Yellow,
            Role::Working => Color::Green,
            Role::Failed | Role::Error => Color::Red,
            _ => Color::Reset,
        })
    }

    fn new(name: &str, color: impl Fn(Role) -> Color) -> Self {
        let mut colors = [Color::Reset; ROLES.len()];
        for (role, _) in ROLES {
            colors[*role as usize] = color(*role);
        }
        Self {
            name: name.to_owned(),
            colors,
        }
    }

    fn from_base16(name: &str, base: &[Rgb; 16]) -> Self {
        // Schemes disagree on how readable base02 to base04 are, so the grays
        // come from the background and text instead.
        let shade = |percent: u16| {
            let mix = |i: usize| {
                let (from, to) = (u16::from(base[0][i]), u16::from(base[5][i]));
                ((from * (100 - percent) + to * percent) / 100) as u8
            };
            [mix(0), mix(1), mix(2)]
        };
        Self::new(name, |role| {
            rgb(match role {
                Role::Background => base[0x0],
                Role::Selection => shade(14),
                Role::Border => shade(30),
                Role::Muted
                | Role::Idle
                | Role::Done
                | Role::Update
                | Role::Thinking
                | Role::ToolResult => shade(66),
                Role::Text | Role::Title | Role::Active | Role::Finding => base[0x5],
                Role::Failed | Role::Error => base[0x8],
                Role::Waking => base[0xA],
                Role::Working => base[0xB],
                Role::Thread | Role::Tool => base[0xC],
                Role::Accent | Role::Key | Role::Agent => base[0xD],
                Role::Question | Role::Prompt => base[0xE],
            })
        })
    }

    fn color(&self, role: Role) -> Color {
        self.colors[role as usize]
    }

    /// Replace role tags with this theme's colors.
    pub fn apply(&self, buffer: &mut Buffer) {
        let resolve = |color: Color, unset: Role| match color {
            Color::Indexed(index) => self.colors.get(usize::from(index)).copied(),
            Color::Reset => Some(self.color(unset)),
            _ => None,
        };
        for cell in &mut buffer.content {
            cell.fg = resolve(cell.fg, Role::Text).unwrap_or(cell.fg);
            cell.bg = resolve(cell.bg, Role::Background).unwrap_or(cell.bg);
        }
    }

    /// Read a base16 or base24 scheme file. The format is flat, so this reads
    /// `key: value` lines rather than general YAML.
    fn parse(name: &str, text: &str) -> Result<Self, String> {
        let mut name = name.to_owned();
        let mut slots = [None; 16];
        let mut overrides = Vec::new();
        let mut in_roles = false;
        for line in text.lines() {
            let entry = line.trim();
            if entry.is_empty() || entry.starts_with('#') {
                continue;
            }
            let Some((key, value)) = entry.split_once(':') else {
                continue;
            };
            let (key, value) = (key.trim().to_ascii_lowercase(), scalar(value));
            if !line.starts_with([' ', '\t']) {
                in_roles = key == "roles";
            }
            if in_roles && !value.is_empty() {
                let role = ROLES.iter().find(|(_, name)| *name == key);
                let Some((role, _)) = role else {
                    let names: Vec<_> = ROLES.iter().map(|(_, name)| *name).collect();
                    return Err(format!("unknown role {key}; roles: {}", names.join(", ")));
                };
                overrides.push((*role, value));
            } else if let Some(slot) = slot(&key) {
                // Base24 adds slots above 0F, which no role uses.
                if let Some(entry) = slots.get_mut(slot) {
                    *entry = Some(hex(value).ok_or_else(|| format!("{key} is not a hex color"))?);
                }
            } else if key == "name" || key == "scheme" {
                name = value.to_owned();
            }
        }

        let mut base = [[0; 3]; 16];
        for (index, slot) in slots.into_iter().enumerate() {
            base[index] = slot.ok_or_else(|| format!("missing color base{index:02X}"))?;
        }
        let mut theme = Self::from_base16(&name, &base);
        for (role, value) in overrides {
            let color = slot(&value.to_ascii_lowercase())
                .and_then(|slot| base.get(slot).copied())
                .or_else(|| hex(value))
                .ok_or_else(|| format!("role color {value} is not base00 to base0F or hex"))?;
            theme.colors[role as usize] = rgb(color);
        }
        Ok(theme)
    }
}

/// The themes `t` cycles through, starting at `spec`: a built-in name or the
/// path of a scheme file. Returns the list and the index to start on.
pub fn load(spec: &str) -> Result<(Vec<Theme>, usize), String> {
    let mut themes = vec![Theme::terminal()];
    for (name, text) in BUILT_IN {
        let mut theme = Theme::parse(name, text).map_err(|err| format!("theme {name}: {err}"))?;
        // Show the name that --theme accepts, not the display name.
        theme.name = (*name).to_owned();
        themes.push(theme);
    }
    if let Some(index) = themes
        .iter()
        .position(|theme| theme.name.eq_ignore_ascii_case(spec))
    {
        return Ok((themes, index));
    }
    let path = Path::new(spec);
    if !path.is_file() {
        let names: Vec<_> = themes.iter().map(|theme| theme.name.as_str()).collect();
        return Err(format!(
            "theme {spec} is not a file or a built-in theme; built-in themes: {}",
            names.join(", ")
        ));
    }
    let text = std::fs::read_to_string(path).map_err(|err| format!("theme {spec}: {err}"))?;
    let name = path.file_stem().unwrap_or_default().to_string_lossy();
    themes.push(Theme::parse(&name, &text).map_err(|err| format!("theme {spec}: {err}"))?);
    let index = themes.len() - 1;
    Ok((themes, index))
}

/// A YAML scalar without its quotes or trailing comment.
fn scalar(value: &str) -> &str {
    let value = value.trim();
    for quote in ['"', '\''] {
        if let Some(rest) = value.strip_prefix(quote) {
            return rest.split(quote).next().unwrap_or_default();
        }
    }
    value.split(" #").next().unwrap_or_default().trim()
}

/// Slot number of a lowercase `baseXX` key.
fn slot(key: &str) -> Option<usize> {
    let digits = key.strip_prefix("base").filter(|rest| rest.len() == 2)?;
    usize::from_str_radix(digits, 16).ok()
}

fn hex(value: &str) -> Option<Rgb> {
    let digits = value.strip_prefix('#').unwrap_or(value);
    if digits.len() != 6 || !digits.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let value = u32::from_str_radix(digits, 16).ok()?;
    let [_, red, green, blue] = value.to_be_bytes();
    Some([red, green, blue])
}

fn rgb([red, green, blue]: Rgb) -> Color {
    Color::Rgb(red, green, blue)
}

#[cfg(test)]
mod tests {
    use super::*;

    const NORD: &str = include_str!("../../themes/nord.yaml");

    #[test]
    fn every_built_in_theme_loads_by_name() {
        let (themes, index) = load(TERMINAL).expect("terminal");
        assert_eq!((themes.len(), index), (BUILT_IN.len() + 1, 0));
        for (name, _) in BUILT_IN {
            let (themes, index) = load(name).expect(name);
            assert_eq!(themes[index].name, *name);
        }
        let err = load("nope").expect_err("unknown theme");
        assert!(err.contains("nord"), "{err}");
    }

    #[test]
    fn roles_follow_the_scheme_and_can_be_overridden() {
        let nord = Theme::parse("nord", NORD).expect("nord");
        assert_eq!(nord.color(Role::Background), Color::Rgb(0x2e, 0x34, 0x40));
        assert_eq!(nord.color(Role::Working), Color::Rgb(0xa3, 0xbe, 0x8c));

        let custom = format!("{NORD}roles:\n  working: base0E\n  tool_result: \"#010203\"\n");
        let theme = Theme::parse("custom", &custom).expect("custom");
        assert_eq!(theme.color(Role::Working), Color::Rgb(0xb4, 0x8e, 0xad));
        assert_eq!(theme.color(Role::ToolResult), Color::Rgb(1, 2, 3));
        assert_eq!(theme.color(Role::Waking), nord.color(Role::Waking));
    }

    #[test]
    fn older_flat_schemes_and_base24_slots_are_accepted() {
        let mut flat = "scheme: 'Old' # comment\n".to_owned();
        for slot in 0..0x18 {
            flat.push_str(&format!("base{slot:02x}: 0000{slot:02x} # note\n"));
        }
        let theme = Theme::parse("file", &flat).expect("flat scheme");
        assert_eq!(theme.name, "Old");
        assert_eq!(theme.color(Role::Failed), Color::Rgb(0, 0, 8));
    }

    #[test]
    fn mistakes_in_a_theme_file_are_reported() {
        let error = |text: &str| Theme::parse("bad", text).expect_err("must fail");
        assert!(error("name: x\n").contains("base00"));
        assert!(error("base00: \"#12\"\n").contains("not a hex color"));
        assert!(error(&format!("{NORD}roles:\n  wakign: base0A\n")).contains("wakign"));
        assert!(error(&format!("{NORD}roles:\n  waking: teal\n")).contains("teal"));
    }
}
