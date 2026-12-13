//! Single-user authentication for the dashboard.
//!
//! Default posture is unchanged from v1: loopback bind, no auth. Auth
//! activates automatically when the bind address is non-loopback, or when
//! `--auth` is passed. The credential is a single 32-byte token resolved in
//! priority order: `NEXORA_TOKEN` env, then `<data>/token` (created `0600` on
//! first run and printed once), then a freshly generated token.
//!
//! Requests authenticate via the `nexora_session` cookie (set by `/login`) or
//! an `Authorization: Bearer <token>` header (for scripts). `/login` and
//! `/healthz` stay public; everything else is gated by [`require_auth`].

use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};
use axum::extract::{Request, State};
use axum::http::header::{HeaderMap, COOKIE};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Redirect, Response};
use axum::middleware::Next;

use crate::server::AppState;

/// Name of the session cookie carrying the token.
pub const COOKIE_NAME: &str = "nexora_session";

/// The shared secret. One token guards the whole single-user dashboard.
#[derive(Clone)]
pub struct Auth {
    pub token: String,
}

impl Auth {
    /// Resolve the credential, or `None` when auth is disabled (loopback and
    /// `--auth` not given). Generates and persists a token on first run.
    pub fn resolve(data_dir: &Path, listen: &str, force: bool) -> Result<Option<Arc<Auth>>> {
        if !(force || !is_loopback(listen)) {
            return Ok(None);
        }
        // Env override wins; the user already knows this value, so nothing is
        // written to disk and nothing is printed.
        if let Ok(t) = std::env::var("NEXORA_TOKEN") {
            let t = t.trim().to_string();
            if !t.is_empty() {
                return Ok(Some(Arc::new(Auth { token: t })));
            }
        }
        let path = data_dir.join("token");
        if path.is_file() {
            let t = std::fs::read_to_string(&path)
                .with_context(|| format!("reading token file {}", path.display()))?
                .trim()
                .to_string();
            if !t.is_empty() {
                return Ok(Some(Arc::new(Auth { token: t })));
            }
        }
        let token = generate_token()?;
        std::fs::create_dir_all(data_dir).with_context(|| format!("creating {}", data_dir.display()))?;
        write_private(&path, token.as_bytes())
            .with_context(|| format!("writing token file {}", path.display()))?;
        // Printed once: this is the only moment the user can copy it.
        println!("nexora: generated auth token (saved to {}):", path.display());
        println!("nexora:   {token}");
        println!("nexora: log in with it at /login, or send it as 'Authorization: Bearer <token>'.");
        Ok(Some(Arc::new(Auth { token })))
    }

    /// Constant-time comparison so a wrong token can't be learned byte by byte
    /// from response timing.
    pub fn is_valid(&self, candidate: &str) -> bool {
        constant_time_eq(self.token.as_bytes(), candidate.as_bytes())
    }
}

/// Middleware gating every route except `/login` and `/healthz`. A no-op when
/// auth is disabled, so the loopback default is byte-for-byte the v1 behavior.
pub async fn require_auth(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    let auth = match &state.auth {
        Some(a) => a.clone(),
        None => return next.run(request).await,
    };
    let path = request.uri().path().to_string();
    if path == "/login" || path == "/healthz" {
        return next.run(request).await;
    }
    if let Some(token) = extract_token(request.headers()) {
        if auth.is_valid(&token) {
            return next.run(request).await;
        }
    }
    // SameSite=Strict is the CSRF defense: a cross-site form POST carries no
    // cookie, so it fails the check above and is rejected here.
    unauthorized(&path).into_response()
}

/// Bearer header first (scripts), then the session cookie (browser).
fn extract_token(headers: &HeaderMap) -> Option<String> {
    if let Some(v) = headers.get(axum::http::header::AUTHORIZATION) {
        if let Ok(s) = v.to_str() {
            if let Some(token) = s.strip_prefix("Bearer ") {
                let token = token.trim();
                if !token.is_empty() {
                    return Some(token.to_string());
                }
            }
        }
    }
    parse_cookie(headers.get(COOKIE)?, COOKIE_NAME)
}

/// Pull one named cookie out of a `Cookie` header value.
fn parse_cookie(header: &axum::http::HeaderValue, name: &str) -> Option<String> {
    let raw = header.to_str().ok()?;
    for pair in raw.split(';') {
        let mut parts = pair.splitn(2, '=');
        let key = parts.next()?.trim();
        let value = parts.next()?.trim();
        if key == name && !value.is_empty() {
            return Some(value.to_string());
        }
    }
    None
}

/// HTML pages get a redirect to the login form; anything machine-readable
/// (API, SSE, fragments) gets a plain 401.
fn unauthorized(path: &str) -> Response {
    let wants_html = path == "/"
        || (path.starts_with("/runs/") && !path.ends_with("/fragment") && !path.ends_with("/stop"))
        || (path.starts_with("/pipelines/") && !path.ends_with("/fragment") && !path.ends_with("/stop"));
    if wants_html {
        Redirect::to("/login").into_response()
    } else {
        StatusCode::UNAUTHORIZED.into_response()
    }
}

/// Set the session cookie on a redirect response. HttpOnly keeps it away from
/// page script; SameSite=Strict stops it riding along on cross-site requests.
pub fn session_cookie(token: &str) -> axum::http::HeaderValue {
    axum::http::HeaderValue::from_str(&format!(
        "{COOKIE_NAME}={token}; Path=/; HttpOnly; SameSite=Strict"
    ))
    .expect("cookie value is hex, always valid")
}

/// Loopback bind addresses that keep the no-auth default.
fn is_loopback(listen: &str) -> bool {
    let host = listen.rsplit_once(':').map(|(h, _)| h).unwrap_or(listen);
    let host = host.trim_start_matches('[').trim_end_matches(']');
    matches!(
        host,
        "127.0.0.1" | "localhost" | "::1" | "0:0:0:0:0:0:0:1"
    )
}

fn generate_token() -> Result<String> {
    use rand::RngCore;
    let mut buf = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut buf);
    Ok(buf.iter().map(|b| format!("{b:02x}")).collect())
}

/// Write a file readable only by its owner (0600) — the token is a secret.
#[cfg(unix)]
fn write_private(path: &Path, bytes: &[u8]) -> Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    use std::io::Write;
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    Ok(())
}

#[cfg(not(unix))]
fn write_private(path: &Path, bytes: &[u8]) -> Result<()> {
    std::fs::write(path, bytes)?;
    Ok(())
}

/// Length-agnostic constant-time equality (no early exit on first difference).
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut acc = 0u8;
    for (x, y) in a.iter().zip(b) {
        acc |= x ^ y;
    }
    acc == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback_detection() {
        assert!(is_loopback("127.0.0.1:7777"));
        assert!(is_loopback("localhost:7777"));
        assert!(is_loopback("[::1]:7777"));
        assert!(!is_loopback("0.0.0.0:7777"));
        assert!(!is_loopback("192.168.1.10:7777"));
        assert!(!is_loopback("127.0.0.2")); // still loopback range, but be strict
    }

    #[test]
    fn constant_time_eq_matches_plain_eq() {
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"ab"));
        assert!(constant_time_eq(b"", b""));
    }

    #[test]
    fn token_validation() {
        let auth = Auth { token: "secret".into() };
        assert!(auth.is_valid("secret"));
        assert!(!auth.is_valid("wrong"));
        assert!(!auth.is_valid(""));
    }

    #[test]
    fn cookie_parsing() {
        let h = axum::http::HeaderValue::from_str("other=1; nexora_session=abc; x=2").unwrap();
        assert_eq!(parse_cookie(&h, COOKIE_NAME).as_deref(), Some("abc"));
        let none = axum::http::HeaderValue::from_str("other=1").unwrap();
        assert_eq!(parse_cookie(&none, COOKIE_NAME), None);
    }

    #[test]
    fn resolve_disabled_on_loopback() {
        let dir = std::env::temp_dir().join(format!("nexora-auth-{}", uuid::Uuid::new_v4()));
        let auth = Auth::resolve(&dir, "127.0.0.1:7777", false).unwrap();
        assert!(auth.is_none(), "loopback without --auth must stay unauthenticated");
        assert!(!dir.join("token").exists(), "no token file should be written");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn resolve_generates_and_persists_0600() {
        let dir = std::env::temp_dir().join(format!("nexora-auth-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let auth = Auth::resolve(&dir, "0.0.0.0:7777", false).unwrap();
        let auth = auth.expect("non-loopback must enable auth");
        assert_eq!(auth.token.len(), 64, "32 bytes as hex");
        let path = dir.join("token");
        assert!(path.is_file());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600, "token file must be owner-only");
        }
        // Second resolve reads the same token back (stable across restarts).
        let again = Auth::resolve(&dir, "0.0.0.0:7777", false).unwrap().unwrap();
        assert_eq!(again.token, auth.token);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn resolve_force_enables_on_loopback() {
        let dir = std::env::temp_dir().join(format!("nexora-auth-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let auth = Auth::resolve(&dir, "127.0.0.1:7777", true).unwrap();
        assert!(auth.is_some(), "--auth must enable auth even on loopback");
        std::fs::remove_dir_all(&dir).ok();
    }
}