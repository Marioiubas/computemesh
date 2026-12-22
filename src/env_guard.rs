//! Keeping credentials out of task environments (issue #10): which `--env`
//! names look like secrets, and which of a worker's own variables its tasks
//! may inherit.
//!
//! These are guards against mistakes, not a security boundary: a secret can
//! have any name, and a native task runs as the worker's user. See "Keys and
//! credentials" in `docs/security-model.md`.

use std::ffi::OsStr;
use std::sync::Arc;

use crate::protocol::is_reserved_env;

/// Does this variable name look like it holds a secret? Case is ignored.
///
/// Narrower than the broker's own rule (`isolation::check_request_bounds`),
/// which refuses any name containing `KEY`, `TOKEN` or `AUTH`: a warning
/// that also fires for `MAX_TOKENS` or `KEYBOARD` would soon be ignored.
pub fn looks_secret(name: &str) -> bool {
    let n = name.to_ascii_uppercase().replace(['-', '.'], "_");
    let last = n.rsplit('_').next().unwrap_or_default();
    matches!(last, "KEY" | "TOKEN")
        || [
            "SECRET",
            "PASSWORD",
            "PASSWD",
            "PASSPHRASE",
            "CREDENTIAL",
            "APIKEY",
            "API_KEY",
            "ACCESS_KEY",
            "PRIVATE_KEY",
        ]
        .iter()
        .any(|w| n.contains(w))
        || (n.starts_with("AWS_") && !matches!(&*n, "AWS_REGION" | "AWS_DEFAULT_REGION"))
}

/// What Windows programs, `cmd` included, need to start at all.
const WINDOWS_BASELINE: [&str; 4] = ["SystemRoot", "SystemDrive", "ComSpec", "PATHEXT"];

/// Which of the worker's own environment variables its tasks inherit.
/// `CMESH_*` is never inherited. The default is everything else.
#[derive(Debug, Clone, Default)]
pub struct InheritedEnv {
    only: Option<Arc<[String]>>,
}

impl InheritedEnv {
    /// Only these variables (and, on Windows, the few no program starts
    /// without). A name that could never match is refused, so that a typo or
    /// a pattern does not silently pass nothing.
    pub fn only(names: Vec<String>) -> Result<Self, String> {
        for n in &names {
            if n.is_empty() || n.contains(['=', '*', '?', '\0']) || n.contains(char::is_whitespace)
            {
                return Err(format!(
                    "{n:?} is not a variable name (names are listed in full, without patterns)"
                ));
            }
            if is_reserved_env(n) {
                return Err(format!("{n} is ComputeMesh's own and never reaches a task"));
            }
        }
        Ok(Self {
            only: Some(names.into()),
        })
    }

    /// The allowlist, or `None` when everything is inherited.
    pub fn names(&self) -> Option<&[String]> {
        self.only.as_deref()
    }

    pub(crate) fn keeps(&self, name: &OsStr) -> bool {
        // Lossy is fine: a name that is not UTF-8 is never listed, and only
        // the ASCII prefix matters for the reserved ones.
        let name = name.to_string_lossy();
        if is_reserved_env(&name) {
            return false;
        }
        let Some(only) = &self.only else {
            return true;
        };
        if cfg!(windows) {
            // Windows variable names ignore case.
            only.iter()
                .map(String::as_str)
                .chain(WINDOWS_BASELINE)
                .any(|n| n.eq_ignore_ascii_case(&name))
        } else {
            only.iter().any(|n| *n == name)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secret_names() {
        for n in [
            "AWS_SECRET_ACCESS_KEY",
            "AWS_ACCESS_KEY_ID",
            "AWS_SESSION_TOKEN",
            "OPENAI_API_KEY",
            "openai_api_key",
            "apikey",
            "KEY",
            "GH_TOKEN",
            "token",
            "PGPASSWORD",
            "DB_PASSWORD_FILE",
            "SSH_PASSPHRASE",
            "GOOGLE_APPLICATION_CREDENTIALS",
            "client-secret",
            "TLS_PRIVATE_KEY_PEM",
        ] {
            assert!(looks_secret(n), "{n}");
        }
        for n in [
            "PATH",
            "MAX_TOKENS",
            "TOKENIZERS_PARALLELISM",
            "KEYBOARD",
            "MONKEY",
            "AUTHOR",
            "SESSION_NAME",
            "AWS_REGION",
            "AWS_DEFAULT_REGION",
            "LEARNING_RATE",
            "",
        ] {
            assert!(!looks_secret(n), "{n}");
        }
    }

    #[test]
    fn inherited_names() {
        let k = |e: &InheritedEnv, n: &str| e.keeps(OsStr::new(n));
        let all = InheritedEnv::default();
        assert!(all.names().is_none());
        assert!(k(&all, "PATH") && k(&all, "AWS_SECRET_ACCESS_KEY"));
        assert!(!k(&all, "CMESH_ADMIN_TOKEN") && !k(&all, "cmesh_worker_token"));

        let e = InheritedEnv::only(vec!["PATH".into(), "HOME".into()]).unwrap();
        assert!(k(&e, "PATH") && k(&e, "HOME"));
        assert!(!k(&e, "AWS_SECRET_ACCESS_KEY") && !k(&e, "PATHS") && !k(&e, "CMESH_ADMIN_TOKEN"));
        assert_eq!(k(&e, "Path"), cfg!(windows));
        assert_eq!(k(&e, "SYSTEMROOT"), cfg!(windows));

        for bad in ["", " ", "LC_*", "A=b", "A B", "CMESH_JOB", "cmesh_x"] {
            assert!(InheritedEnv::only(vec![bad.into()]).is_err(), "{bad:?}");
        }
    }
}
