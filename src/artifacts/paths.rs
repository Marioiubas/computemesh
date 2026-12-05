//! Validated, portable relative paths.
//!
//! A [`RelPath`] is the only way a path enters a manifest, a staging
//! operation or a collection result. It is designed so that joining it onto
//! any root directory, on Unix or Windows, can only name something *below*
//! that root, and so that it means the same file on every platform.
//!
//! # Rules
//!
//! * valid UTF-8 (guaranteed by `&str`), `/` is the only separator;
//! * not empty, at most [`MAX_PATH_BYTES`] bytes and [`MAX_DEPTH`] components,
//!   each component at most [`MAX_COMPONENT_BYTES`] bytes;
//! * no leading `/` (absolute), no trailing `/`, no empty component (`a//b`);
//! * no `.` or `..` component;
//! * no `\` (a Windows separator), no `:` (drive letters such as `C:`, and
//!   NTFS alternate data streams such as `a:stream`);
//! * no NUL or other ASCII control character, and none of `< > " | ? *`,
//!   which Windows forbids in file names;
//! * no component ending in `.` or space (Windows silently strips those, so
//!   `a.` and `a` would be the same file);
//! * no reserved Windows device name as a component, with or without an
//!   extension and in any case: `CON`, `PRN`, `AUX`, `NUL`, `COM0`-`COM9`,
//!   `LPT0`-`LPT9`, plus the superscript-digit forms `COM¹` etc.
//!
//! These rules are stricter than any one filesystem needs, on purpose: a
//! manifest built on Linux must stage identically on macOS and Windows.
//!
//! Case-insensitive collisions (`A.txt` vs `a.txt`) are a property of a *set*
//! of paths, so they are checked by the manifest, see [`RelPath::fold_key`].
//! Unicode normalisation (NFC vs NFD) is **not** folded: two names that differ
//! only in normalisation are distinct here but may collide on APFS/HFS+.
//! Staging still refuses to overwrite, so such a collision fails loudly
//! rather than silently merging files.

use std::fmt;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::error::{ArtifactError, Result};

/// Longest accepted path, in bytes of UTF-8.
pub const MAX_PATH_BYTES: usize = 1024;
/// Longest accepted single component, in bytes (the common filesystem limit).
pub const MAX_COMPONENT_BYTES: usize = 255;
/// Most components (directory depth + 1) accepted.
pub const MAX_DEPTH: usize = 64;

const WINDOWS_FORBIDDEN: &[char] = &['<', '>', '"', '|', '?', '*', ':', '\\'];
const GLOB_CHARS: &[char] = &['*', '?', '[', ']', '!'];

/// A validated relative path. See the [module docs](self) for the rules.
///
/// Ordering is bytewise on the UTF-8 string, which is the canonical order of
/// manifest entries.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RelPath(String);

impl RelPath {
    /// Validates `s` as a relative path.
    pub fn parse(s: &str) -> Result<Self> {
        validate(s, false)?;
        Ok(RelPath(s.to_string()))
    }

    /// Builds a `RelPath` from a native relative path (for example one found
    /// while walking a directory). Fails if any component is not valid UTF-8
    /// or breaks the rules.
    pub fn from_native(p: &Path) -> Result<Self> {
        let mut parts = Vec::new();
        for c in p.components() {
            match c {
                std::path::Component::Normal(os) => match os.to_str() {
                    Some(s) => parts.push(s),
                    None => {
                        return Err(ArtifactError::path(
                            &os.to_string_lossy(),
                            "component is not valid UTF-8",
                        ))
                    }
                },
                _ => {
                    return Err(ArtifactError::path(
                        &p.to_string_lossy(),
                        "not a plain relative path",
                    ))
                }
            }
        }
        RelPath::parse(&parts.join("/"))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The `/`-separated components.
    pub fn components(&self) -> impl Iterator<Item = &str> {
        self.0.split('/')
    }

    /// Number of components.
    pub fn depth(&self) -> usize {
        self.components().count()
    }

    /// The last component.
    pub fn file_name(&self) -> &str {
        self.0.rsplit('/').next().unwrap_or(&self.0)
    }

    /// The parent path, or `None` for a single-component path.
    pub fn parent(&self) -> Option<RelPath> {
        self.0.rfind('/').map(|i| RelPath(self.0[..i].to_string()))
    }

    /// `self/other`. Fails only if the result is too long or too deep.
    pub fn join(&self, other: &RelPath) -> Result<RelPath> {
        RelPath::parse(&format!("{}/{}", self.0, other.0))
    }

    /// Joins onto a native root. Because every component is a plain name,
    /// the result is always strictly below `root` lexically. (Symlinks that
    /// already exist under `root` are a separate concern; see the staging
    /// and collection code.)
    pub fn to_native(&self, root: &Path) -> PathBuf {
        let mut p = root.to_path_buf();
        for c in self.components() {
            p.push(c);
        }
        p
    }

    /// Key used to detect collisions on case-insensitive filesystems:
    /// Unicode lowercase of the whole path.
    pub fn fold_key(&self) -> String {
        self.0.to_lowercase()
    }

    /// True if `self` is a strict ancestor directory of `other`
    /// (`a` of `a/b`, but not of `ab`).
    pub fn is_ancestor_of(&self, other: &RelPath) -> bool {
        other.0.len() > self.0.len()
            && other.0.starts_with(&self.0)
            && other.0.as_bytes()[self.0.len()] == b'/'
    }
}

impl fmt::Display for RelPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Debug for RelPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RelPath({:?})", self.0)
    }
}

impl std::str::FromStr for RelPath {
    type Err = ArtifactError;
    fn from_str(s: &str) -> Result<Self> {
        RelPath::parse(s)
    }
}

impl Serialize for RelPath {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for RelPath {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let s = <std::borrow::Cow<'de, str>>::deserialize(d)?;
        RelPath::parse(&s).map_err(serde::de::Error::custom)
    }
}

/// Validates a whole path. With `allow_glob`, the glob metacharacters
/// `* ? [ ] !` are accepted inside components (used by
/// [`super::glob::GlobPattern`]); every other rule is identical.
pub(crate) fn validate(s: &str, allow_glob: bool) -> Result<()> {
    if s.is_empty() {
        return Err(ArtifactError::path(s, "empty path"));
    }
    if s.len() > MAX_PATH_BYTES {
        return Err(ArtifactError::path(
            s,
            format!("longer than {MAX_PATH_BYTES} bytes"),
        ));
    }
    if s.starts_with('/') {
        return Err(ArtifactError::path(s, "absolute path"));
    }
    let mut depth = 0;
    for comp in s.split('/') {
        depth += 1;
        if depth > MAX_DEPTH {
            return Err(ArtifactError::path(
                s,
                format!("deeper than {MAX_DEPTH} components"),
            ));
        }
        validate_component(s, comp, allow_glob)?;
    }
    Ok(())
}

fn validate_component(path: &str, comp: &str, allow_glob: bool) -> Result<()> {
    if comp.is_empty() {
        return Err(ArtifactError::path(
            path,
            "empty component (`//` or trailing `/`)",
        ));
    }
    if comp == "." || comp == ".." {
        return Err(ArtifactError::path(path, "`.` or `..` component"));
    }
    if comp.len() > MAX_COMPONENT_BYTES {
        return Err(ArtifactError::path(
            path,
            format!("component longer than {MAX_COMPONENT_BYTES} bytes"),
        ));
    }
    for c in comp.chars() {
        if c == '\0' {
            return Err(ArtifactError::path(path, "NUL character"));
        }
        if c.is_ascii_control() {
            return Err(ArtifactError::path(path, "control character"));
        }
        if c == '\\' {
            return Err(ArtifactError::path(
                path,
                "backslash (use `/` as the separator)",
            ));
        }
        if c == ':' {
            return Err(ArtifactError::path(
                path,
                "`:` (drive letters and alternate data streams are not portable)",
            ));
        }
        if WINDOWS_FORBIDDEN.contains(&c) && !(allow_glob && GLOB_CHARS.contains(&c)) {
            return Err(ArtifactError::path(
                path,
                format!("character {c:?} is not portable"),
            ));
        }
    }
    if comp.ends_with('.') || comp.ends_with(' ') {
        return Err(ArtifactError::path(
            path,
            "component ends with `.` or space (stripped by Windows)",
        ));
    }
    if is_reserved_windows_name(comp) {
        return Err(ArtifactError::path(path, "reserved Windows device name"));
    }
    Ok(())
}

/// `CON`, `con.txt`, `Com1.tar.gz`, `LPT¹` ... Windows treats the part
/// before the first `.` (after trimming trailing spaces) as the device name.
fn is_reserved_windows_name(comp: &str) -> bool {
    let stem = comp.split('.').next().unwrap_or(comp).trim_end_matches(' ');
    let upper = stem.to_uppercase();
    match upper.as_str() {
        "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$" => true,
        _ => {
            // Char-based, not byte-based: the name may be arbitrary Unicode.
            let rest = match upper
                .strip_prefix("COM")
                .or_else(|| upper.strip_prefix("LPT"))
            {
                Some(r) => r,
                None => return false,
            };
            let mut chars = rest.chars();
            match (chars.next(), chars.next()) {
                (Some(d), None) => d.is_ascii_digit() || matches!(d, '¹' | '²' | '³'),
                _ => false,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bad(s: &str) {
        assert!(RelPath::parse(s).is_err(), "accepted {s:?}");
    }

    fn good(s: &str) {
        let p = RelPath::parse(s).unwrap_or_else(|e| panic!("rejected {s:?}: {e}"));
        assert_eq!(p.as_str(), s);
    }

    #[test]
    fn adversarial_paths_rejected() {
        for s in [
            "",
            "../x",
            "..",
            ".",
            "a/../../x",
            "a/..",
            "a/./b",
            "./a",
            "/etc/passwd",
            "/",
            "a/",
            "a//b",
            "C:\\x",
            "C:x",
            "c:/x",
            "a\\b",
            "\\\\server\\share",
            "a:stream",
            "CON",
            "con",
            "Con.txt",
            "a/NUL",
            "nul.tar.gz",
            "COM1",
            "com9.log",
            "LPT1",
            "lpt0",
            "COM¹",
            "CONIN$",
            "AUX .txt",
            "a\0b",
            "a\nb",
            "a\x7fb",
            "a*b",
            "a?b",
            "a<b",
            "a>b",
            "a|b",
            "a\"b",
            "trailingdot.",
            "trailingspace ",
            "dir./x",
        ] {
            bad(s);
        }
    }

    #[test]
    fn short_non_ascii_names_do_not_panic() {
        // Regression (found by proptest): reserved-name detection sliced
        // bytes and panicked on a 4-byte character.
        for s in ["𑓐", "é", "ÉÉ", "日本", "C𑓐", "CO𑓐", "COM𑓐", "LPTé"] {
            good(s);
        }
    }

    #[test]
    fn length_and_depth_bounds() {
        good(&"a".repeat(MAX_COMPONENT_BYTES));
        bad(&"a".repeat(MAX_COMPONENT_BYTES + 1));
        let deep = vec!["d"; MAX_DEPTH].join("/");
        good(&deep);
        bad(&format!("{deep}/d"));
        let long = vec!["x".repeat(200); 5].join("/");
        assert_eq!(long.len(), 1004);
        good(&long);
        bad(&vec!["x".repeat(200); 6].join("/"));
        bad(&"a/".repeat(10_000));
    }

    #[test]
    fn ordinary_paths_accepted() {
        for s in [
            "a",
            "a/b/c.txt",
            ".hidden",
            "..double",
            "a..b",
            "con_tent",
            "console",
            "COM10",
            "LPT",
            "frames/0001.png",
            "日本語/ファイル.txt",
            "with space/x y",
            "[brackets]",
            "a!b",
        ] {
            good(s);
        }
    }

    #[test]
    fn helpers() {
        let p = RelPath::parse("a/b/c").unwrap();
        assert_eq!(p.depth(), 3);
        assert_eq!(p.file_name(), "c");
        assert_eq!(p.parent().unwrap().as_str(), "a/b");
        assert!(RelPath::parse("a").unwrap().parent().is_none());
        assert!(RelPath::parse("a").unwrap().is_ancestor_of(&p));
        assert!(!RelPath::parse("a/b/c").unwrap().is_ancestor_of(&p));
        assert!(!RelPath::parse("a/b/c")
            .unwrap()
            .is_ancestor_of(&RelPath::parse("a/b/cd").unwrap()));
        assert_eq!(RelPath::parse("A/B.txt").unwrap().fold_key(), "a/b.txt");
        let root = Path::new("root");
        assert_eq!(p.to_native(root), root.join("a").join("b").join("c"));
        assert_eq!(
            RelPath::from_native(&Path::new("x").join("y"))
                .unwrap()
                .as_str(),
            "x/y"
        );
        assert!(RelPath::from_native(Path::new("../x")).is_err());
        assert!(RelPath::from_native(Path::new("/x")).is_err());
        let j: RelPath = serde_json::from_str("\"a/b\"").unwrap();
        assert_eq!(j.as_str(), "a/b");
        assert!(serde_json::from_str::<RelPath>("\"../b\"").is_err());
    }
}
