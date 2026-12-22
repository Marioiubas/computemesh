//! A small glob matcher for output collection.
//!
//! Syntax (matched against `/`-separated [`RelPath`]s, case-sensitively):
//!
//! * `*` matches any run of characters within one component (including none);
//! * `?` matches exactly one character within one component;
//! * `[abc]`, `[a-z]`, `[!a-z]` match one character from (or not from) a set;
//! * `**` as a *whole component* matches zero or more components, so
//!   `out/**/*.png` matches `out/a.png` and `out/x/y/a.png`. A trailing `**`
//!   matches one or more components: `out/**` is everything inside `out`
//!   (not a file named `out`), and `**` alone matches every path.
//!
//! `*` and `?` match a leading `.` too (no special hidden-file rule).
//! Patterns follow the same rules as [`RelPath`] (no `..`, no absolute
//! paths, no `\`, bounded length) except that the metacharacters above are
//! allowed, so a pattern can never reach outside the workspace.
//!
//! Matching is `O(pattern components × path components × component length)`;
//! there is no exponential backtracking across `**`.

use std::fmt;

use super::error::{ArtifactError, Result};
use super::paths::{validate, RelPath};

#[derive(Clone, Debug, PartialEq, Eq)]
enum Tok {
    Lit(char),
    Any,  // ?
    Star, // *
    Class {
        negated: bool,
        ranges: Vec<(char, char)>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Seg {
    DoubleStar,
    Toks(Vec<Tok>),
}

/// A validated glob pattern. See the [module docs](self).
#[derive(Clone, PartialEq, Eq)]
pub struct GlobPattern {
    src: String,
    segs: Vec<Seg>,
}

impl GlobPattern {
    pub fn parse(s: &str) -> Result<Self> {
        validate(s, true)?;
        let mut segs: Vec<Seg> = Vec::new();
        for comp in s.split('/') {
            if comp == "**" {
                if segs.last() != Some(&Seg::DoubleStar) {
                    segs.push(Seg::DoubleStar);
                }
                continue;
            }
            if comp.contains("**") {
                return Err(ArtifactError::path(
                    s,
                    "`**` must be a whole path component",
                ));
            }
            segs.push(Seg::Toks(parse_component(s, comp)?));
        }
        Ok(GlobPattern {
            src: s.to_string(),
            segs,
        })
    }

    pub fn as_str(&self) -> &str {
        &self.src
    }

    /// No metacharacters: the pattern matches exactly one path, its own text.
    pub fn is_literal(&self) -> bool {
        self.segs.iter().all(|s| match s {
            Seg::DoubleStar => false,
            Seg::Toks(t) => t.iter().all(|t| matches!(t, Tok::Lit(_))),
        })
    }

    /// Does the pattern match this path?
    pub fn matches(&self, path: &RelPath) -> bool {
        let comps: Vec<&str> = path.components().collect();
        self.matches_components(&comps)
    }

    /// Matches a raw `/`-separated string that may not be a valid
    /// [`RelPath`] (used to decide whether an invalid workspace file was
    /// *wanted*, so it can be reported instead of silently skipped).
    pub(crate) fn matches_str(&self, path: &str) -> bool {
        let comps: Vec<&str> = path.split('/').collect();
        self.matches_components(&comps)
    }

    fn matches_components(&self, comps: &[&str]) -> bool {
        let p = &self.segs;
        // dp[i][j]: p[i..] matches comps[j..]
        let (np, nc) = (p.len(), comps.len());
        let mut dp = vec![vec![false; nc + 1]; np + 1];
        dp[np][nc] = true;
        for i in (0..np).rev() {
            for j in (0..=nc).rev() {
                dp[i][j] = match &p[i] {
                    // A trailing `**` matches one or more components, so
                    // `out/**` means "everything inside out", not `out` itself.
                    Seg::DoubleStar if i + 1 == np => j < nc,
                    Seg::DoubleStar => dp[i + 1][j] || (j < nc && dp[i][j + 1]),
                    Seg::Toks(t) => j < nc && dp[i + 1][j + 1] && match_component(t, comps[j]),
                };
            }
        }
        dp[0][0]
    }
}

impl fmt::Display for GlobPattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.src)
    }
}

impl fmt::Debug for GlobPattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "GlobPattern({:?})", self.src)
    }
}

impl std::str::FromStr for GlobPattern {
    type Err = ArtifactError;
    fn from_str(s: &str) -> Result<Self> {
        GlobPattern::parse(s)
    }
}

fn parse_component(path: &str, comp: &str) -> Result<Vec<Tok>> {
    let chars: Vec<char> = comp.chars().collect();
    let mut toks = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        match chars[i] {
            '*' => {
                if toks.last() != Some(&Tok::Star) {
                    toks.push(Tok::Star);
                }
                i += 1;
            }
            '?' => {
                toks.push(Tok::Any);
                i += 1;
            }
            '[' => {
                let mut j = i + 1;
                let negated = j < chars.len() && chars[j] == '!';
                if negated {
                    j += 1;
                }
                let mut ranges = Vec::new();
                let start = j;
                while j < chars.len() && (chars[j] != ']' || j == start) {
                    let lo = chars[j];
                    if j + 2 < chars.len() && chars[j + 1] == '-' && chars[j + 2] != ']' {
                        let hi = chars[j + 2];
                        if hi < lo {
                            return Err(ArtifactError::path(path, "reversed range in `[...]`"));
                        }
                        ranges.push((lo, hi));
                        j += 3;
                    } else {
                        ranges.push((lo, lo));
                        j += 1;
                    }
                }
                if j >= chars.len() {
                    return Err(ArtifactError::path(path, "unterminated `[`"));
                }
                toks.push(Tok::Class { negated, ranges });
                i = j + 1;
            }
            ']' => return Err(ArtifactError::path(path, "unmatched `]`")),
            c => {
                toks.push(Tok::Lit(c));
                i += 1;
            }
        }
    }
    Ok(toks)
}

fn tok_matches_char(t: &Tok, c: char) -> bool {
    match t {
        Tok::Lit(l) => *l == c,
        Tok::Any => true,
        Tok::Class { negated, ranges } => {
            let inside = ranges.iter().any(|&(lo, hi)| lo <= c && c <= hi);
            inside != *negated
        }
        Tok::Star => unreachable!(),
    }
}

/// Classic iterative wildcard match with single-star backtracking: linear in
/// practice, `O(len(pattern) × len(name))` worst case.
fn match_component(toks: &[Tok], name: &str) -> bool {
    let s: Vec<char> = name.chars().collect();
    let (mut p, mut i) = (0usize, 0usize);
    let mut star: Option<(usize, usize)> = None;
    while i < s.len() {
        if p < toks.len() && toks[p] == Tok::Star {
            star = Some((p, i));
            p += 1;
        } else if p < toks.len() && tok_matches_char(&toks[p], s[i]) {
            p += 1;
            i += 1;
        } else if let Some((sp, si)) = star {
            p = sp + 1;
            i = si + 1;
            star = Some((sp, si + 1));
        } else {
            return false;
        }
    }
    while p < toks.len() && toks[p] == Tok::Star {
        p += 1;
    }
    p == toks.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn m(pat: &str, path: &str) -> bool {
        GlobPattern::parse(pat)
            .unwrap()
            .matches(&RelPath::parse(path).unwrap())
    }

    #[test]
    fn wildcards() {
        assert!(m("*.png", "a.png"));
        assert!(m("*.png", ".png"));
        assert!(!m("*.png", "dir/a.png"));
        assert!(m("frame_???.exr", "frame_001.exr"));
        assert!(!m("frame_???.exr", "frame_01.exr"));
        assert!(m("a*b*c", "abc"));
        assert!(m("a*b*c", "axxbyyc"));
        assert!(!m("a*b*c", "axxbyy"));
        assert!(m("out/*", "out/x"));
        assert!(!m("out/*", "out/x/y"));
        assert!(m("exact.txt", "exact.txt"));
        assert!(!m("exact.txt", "Exact.txt"));
    }

    #[test]
    fn classes() {
        assert!(m("f[0-9].txt", "f7.txt"));
        assert!(!m("f[0-9].txt", "fa.txt"));
        assert!(m("f[!0-9].txt", "fa.txt"));
        assert!(!m("f[!0-9].txt", "f1.txt"));
        assert!(m("[abc]", "b"));
        assert!(m("[]]x", "]x"));
        assert!(GlobPattern::parse("[abc").is_err());
        assert!(GlobPattern::parse("a]").is_err());
        assert!(GlobPattern::parse("[z-a]").is_err());
    }

    #[test]
    fn double_star() {
        assert!(m("**", "a"));
        assert!(m("**", "a/b/c"));
        assert!(m("out/**/*.png", "out/a.png"));
        assert!(m("out/**/*.png", "out/x/y/a.png"));
        assert!(!m("out/**/*.png", "other/a.png"));
        assert!(m("**/*.log", "x.log"));
        assert!(m("**/*.log", "a/b/x.log"));
        assert!(m("a/**", "a/b"));
        assert!(m("a/**", "a/b/c"));
        assert!(!m("a/**", "a"));
        assert!(!m("a/**", "b/a"));
        assert!(m("a/**/**/b", "a/b"));
        assert!(GlobPattern::parse("a**").is_err());
        assert!(GlobPattern::parse("**x/y").is_err());
    }

    #[test]
    fn pattern_obeys_path_rules() {
        for s in [
            "../*", "a/../*", "/abs/*", "C:/*", "a\\*", "", "a//b", "./*", "CON", "x\0",
        ] {
            assert!(GlobPattern::parse(s).is_err(), "accepted {s:?}");
        }
    }

    #[test]
    fn no_exponential_blowup() {
        let pat = GlobPattern::parse(&"*a".repeat(40)).unwrap();
        let path = RelPath::parse(&"a".repeat(200)).unwrap();
        assert!(pat.matches(&path));
        let path = RelPath::parse(&format!("{}b", "a".repeat(200))).unwrap();
        assert!(!pat.matches(&path));
        let deep = GlobPattern::parse(&vec!["**/x"; 30].join("/")).unwrap();
        let p = RelPath::parse(&vec!["x"; 60].join("/")).unwrap();
        assert!(deep.matches(&p));
    }
}
