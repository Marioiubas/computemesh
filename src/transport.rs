//! Encrypted transport: TLS 1.3 with SSH-style certificate pinning.
//!
//! There is no CA. On first start the coordinator generates a self-signed
//! certificate and key ([`ServerIdentity::load_or_create`]) and keeps them in
//! its state directory, so its identity survives restarts. The identity is
//! the SHA-256 fingerprint of the certificate (`sha256:<64 hex>`), which the
//! coordinator prints. Workers and clients are given that fingerprint and
//! [`connect`] refuses any server whose certificate does not hash to it. The
//! TLS handshake signatures are still verified, so the server must hold the
//! private key matching the pinned certificate. There is no trust on first
//! use and no way to connect without a pin.
//!
//! Both stream types implement `AsyncRead + AsyncWrite`, so they work with
//! [`crate::protocol::read_msg`] / [`crate::protocol::write_msg`] directly or
//! after [`tokio::io::split`] into separate reader and writer halves.
//!
//! ```no_run
//! # async fn demo() -> anyhow::Result<()> {
//! use computemesh::transport::{self, ServerIdentity};
//! // Coordinator
//! let id = ServerIdentity::load_or_create("state".as_ref())?;
//! println!("fingerprint: {}", id.fingerprint());
//! let acceptor = id.acceptor();
//! let listener = tokio::net::TcpListener::bind("0.0.0.0:7878").await?;
//! let (tcp, _addr) = listener.accept().await?;
//! let tls = transport::accept(&acceptor, tcp).await?;
//! let (rd, wr) = tokio::io::split(tls);
//! # drop((rd, wr));
//! // Worker / client
//! let tls = transport::connect("10.0.0.2:7878", "sha256:ab12...").await?;
//! # drop(tls);
//! # Ok(()) }
//! ```

use std::fmt;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{self, Poll};
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, WebPkiSupportedAlgorithms};
use rustls::{CertificateError, DigitallySignedStruct, OtherError, SignatureScheme};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

pub use tokio_rustls::TlsAcceptor;

/// Server side of an accepted TLS connection.
pub type ServerStream = tokio_rustls::server::TlsStream<Socket>;
/// Client side of an established TLS connection.
pub type ClientStream = tokio_rustls::client::TlsStream<Socket>;

/// A TCP connection on which a write never raises SIGPIPE.
///
/// The `cmesh` binary ends on SIGPIPE, so that `cmesh status | head` stops
/// quietly. Rust's standard library keeps plain writes to a socket from
/// raising it, but on Linux not vectored ones, and TLS uses those. A worker
/// that was sending when its coordinator went away was killed. This type
/// leaves out `poll_write_vectored`, so that every write is a plain one. TLS
/// records are written one at a time then, at most 16 KiB each.
#[derive(Debug)]
pub struct Socket(TcpStream);

impl AsyncRead for Socket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut task::Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for Socket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut task::Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut task::Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut task::Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

/// Upper bound on the TLS handshake, on both sides. A peer that connects
/// and then stalls (or speaks something other than TLS) is dropped after it.
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// Upper bound on establishing the TCP connection in [`connect`].
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Certificate file inside the state directory (public; safe to share).
pub const CERT_FILE: &str = "coordinator-cert.pem";
/// Private key file inside the state directory (created with mode 0600).
pub const KEY_FILE: &str = "coordinator-key.pem";

/// Name placed in the certificate and used as the (unsent) TLS server name.
/// It is not used for trust decisions: only the fingerprint pin is.
const CERT_NAME: &str = "computemesh";
const FINGERPRINT_PREFIX: &str = "sha256:";

/// Failures of [`connect`] and [`accept`], carried inside the returned
/// `anyhow::Error`. Callers that need to react differently (for example a
/// worker that should stop retrying on a fingerprint mismatch) can use
/// `err.downcast_ref::<TransportError>()`.
#[derive(Debug)]
pub enum TransportError {
    /// TCP connection could not be established.
    Unreachable { addr: String, reason: String },
    /// The server's certificate does not match the pinned fingerprint.
    FingerprintMismatch { expected: String, actual: String },
    /// The handshake did not complete within [`HANDSHAKE_TIMEOUT`].
    HandshakeTimeout { peer: String, after: Duration },
    /// The TLS handshake failed for another reason (peer is not speaking
    /// TLS, protocol error, bad signature, connection reset, ...).
    Handshake { peer: String, reason: String },
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unreachable { addr, reason } => {
                write!(f, "cannot reach coordinator at {addr}: {reason}")
            }
            Self::FingerprintMismatch { expected, actual } => write!(
                f,
                "coordinator fingerprint mismatch (possible man-in-the-middle or wrong \
                 coordinator): expected {expected}, server presented {actual}. Compare with \
                 the fingerprint the coordinator prints at startup; do not connect until \
                 they match"
            ),
            Self::HandshakeTimeout { peer, after } => {
                write!(f, "TLS handshake with {peer} timed out after {after:?}")
            }
            Self::Handshake { peer, reason } => {
                write!(f, "TLS handshake with {peer} failed: {reason}")
            }
        }
    }
}

impl std::error::Error for TransportError {}

/// The coordinator's persistent TLS identity.
#[derive(Clone)]
pub struct ServerIdentity {
    fingerprint: String,
    acceptor: TlsAcceptor,
}

impl fmt::Debug for ServerIdentity {
    // Never print key material.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerIdentity")
            .field("fingerprint", &self.fingerprint)
            .finish_non_exhaustive()
    }
}

impl ServerIdentity {
    /// Loads the identity from `dir` ([`CERT_FILE`] + [`KEY_FILE`]), or
    /// generates and stores a new one if neither file exists. Fails with an
    /// explanatory error if only one of them exists or either is corrupt
    /// (rather than silently replacing the identity, which would change the
    /// fingerprint every worker has pinned).
    pub fn load_or_create(dir: &Path) -> Result<Self> {
        let cert_path = dir.join(CERT_FILE);
        let key_path = dir.join(KEY_FILE);
        let cert_exists = exists(&cert_path)?;
        let key_exists = exists(&key_path)?;
        match (cert_exists, key_exists) {
            (true, true) => {}
            (false, false) => create_identity(dir, &cert_path, &key_path)?,
            _ => {
                let (present, missing) = if cert_exists {
                    (&cert_path, &key_path)
                } else {
                    (&key_path, &cert_path)
                };
                bail!(
                    "incomplete coordinator identity: {} exists but {} is missing. Restore the \
                     missing file from backup, or delete {} to generate a new identity (workers \
                     and clients will then need the new fingerprint)",
                    present.display(),
                    missing.display(),
                    present.display()
                );
            }
        }
        Self::load(&cert_path, &key_path)
    }

    fn load(cert_path: &Path, key_path: &Path) -> Result<Self> {
        let corrupt_hint =
            "the coordinator identity is corrupt; restore it from backup, or delete \
                            both files to generate a new identity (workers and clients will then \
                            need the new fingerprint)";

        let cert_pem =
            fs::read(cert_path).with_context(|| format!("reading {}", cert_path.display()))?;
        let certs = CertificateDer::pem_slice_iter(&cert_pem)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| {
                anyhow!(
                    "{} is not a valid PEM certificate ({e}); {corrupt_hint}",
                    cert_path.display()
                )
            })?;
        if certs.len() != 1 {
            bail!(
                "{} must contain exactly one certificate, found {}; {corrupt_hint}",
                cert_path.display(),
                certs.len()
            );
        }

        #[cfg(unix)]
        warn_if_key_exposed(key_path);
        let key_pem =
            fs::read(key_path).with_context(|| format!("reading {}", key_path.display()))?;
        let key = PrivateKeyDer::from_pem_slice(&key_pem).map_err(|e| {
            anyhow!(
                "{} is not a valid PEM private key ({e}); {corrupt_hint}",
                key_path.display()
            )
        })?;

        let fingerprint = fingerprint_of(&certs[0]);
        // `with_single_cert` parses the key and checks that it matches the
        // certificate's public key, so a mismatched or truncated pair fails
        // here at startup rather than on the first connection.
        let config = rustls::ServerConfig::builder_with_provider(provider())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .context("configuring TLS")?
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(|e| {
                anyhow!(
                    "{} and {} are not a usable certificate/key pair ({e}); {corrupt_hint}",
                    cert_path.display(),
                    key_path.display()
                )
            })?;

        Ok(Self {
            fingerprint,
            acceptor: TlsAcceptor::from(Arc::new(config)),
        })
    }

    /// The pinnable identity, `sha256:` followed by 64 lowercase hex chars.
    pub fn fingerprint(&self) -> &str {
        &self.fingerprint
    }

    /// A cheap handle (reference-counted) for accepting connections.
    pub fn acceptor(&self) -> TlsAcceptor {
        self.acceptor.clone()
    }
}

/// Runs the server side of the TLS handshake on an accepted TCP connection,
/// bounded by [`HANDSHAKE_TIMEOUT`]. Run it inside the per-connection task
/// (not the accept loop) so one slow peer cannot stall other connections.
pub async fn accept(acceptor: &TlsAcceptor, tcp: TcpStream) -> Result<ServerStream> {
    accept_within(acceptor, tcp, HANDSHAKE_TIMEOUT).await
}

async fn accept_within(
    acceptor: &TlsAcceptor,
    tcp: TcpStream,
    limit: Duration,
) -> Result<ServerStream> {
    let peer = peer_name(&tcp);
    match tokio::time::timeout(limit, acceptor.accept(Socket(tcp))).await {
        Ok(Ok(stream)) => Ok(stream),
        Ok(Err(e)) => Err(TransportError::Handshake {
            peer,
            reason: e.to_string(),
        }
        .into()),
        Err(_) => Err(TransportError::HandshakeTimeout { peer, after: limit }.into()),
    }
}

/// Connects to `addr`, performs the TLS handshake and accepts the server only
/// if its certificate matches `fingerprint` (any form accepted by
/// [`parse_fingerprint`]). Sets `TCP_NODELAY`. Errors carry a
/// [`TransportError`] distinguishing unreachable, fingerprint mismatch,
/// timeout and other handshake failures.
pub async fn connect(addr: &str, fingerprint: &str) -> Result<ClientStream> {
    let pin = decode_fingerprint(&parse_fingerprint(fingerprint)?);

    let tcp = match tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(addr)).await {
        Ok(Ok(tcp)) => tcp,
        Ok(Err(e)) => {
            return Err(TransportError::Unreachable {
                addr: addr.to_string(),
                reason: e.to_string(),
            }
            .into())
        }
        Err(_) => {
            return Err(TransportError::Unreachable {
                addr: addr.to_string(),
                reason: format!("timed out after {CONNECT_TIMEOUT:?}"),
            }
            .into())
        }
    };
    tcp.set_nodelay(true)?;
    handshake_client(tcp, addr, pin).await
}

async fn handshake_client(tcp: TcpStream, addr: &str, pin: [u8; 32]) -> Result<ClientStream> {
    let provider = provider();
    let verifier = Arc::new(PinnedVerifier {
        pin,
        algorithms: provider.signature_verification_algorithms,
    });
    let mut config = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .context("configuring TLS")?
        .dangerous() // custom verifier: pinning instead of a CA, see PinnedVerifier
        .with_custom_certificate_verifier(verifier)
        .with_no_client_auth();
    // The name is meaningless here; don't put it on the wire.
    config.enable_sni = false;

    let connector = TlsConnector::from(Arc::new(config));
    let name = ServerName::try_from(CERT_NAME).expect("static server name is valid");
    let peer = addr.to_string();
    match tokio::time::timeout(HANDSHAKE_TIMEOUT, connector.connect(name, Socket(tcp))).await {
        Ok(Ok(stream)) => Ok(stream),
        Ok(Err(e)) => {
            if let Some(actual) = pin_mismatch(&e) {
                return Err(TransportError::FingerprintMismatch {
                    expected: render_fingerprint(&pin),
                    actual,
                }
                .into());
            }
            Err(TransportError::Handshake {
                peer,
                reason: e.to_string(),
            }
            .into())
        }
        Err(_) => Err(TransportError::HandshakeTimeout {
            peer,
            after: HANDSHAKE_TIMEOUT,
        }
        .into()),
    }
}

/// Normalises a user-supplied fingerprint to `sha256:<64 lowercase hex>`.
/// Accepts upper or lower case, with or without the `sha256:` prefix, and
/// with or without colons between bytes (`AB:12:...`).
pub fn parse_fingerprint(s: &str) -> Result<String> {
    let t = s.trim();
    let body = match t.get(..FINGERPRINT_PREFIX.len()) {
        Some(p) if p.eq_ignore_ascii_case(FINGERPRINT_PREFIX) => &t[FINGERPRINT_PREFIX.len()..],
        _ => t,
    };
    let hex: String = body
        .chars()
        .filter(|c| *c != ':')
        .map(|c| c.to_ascii_lowercase())
        .collect();
    if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        bail!(
            "invalid coordinator fingerprint {s:?}: expected `sha256:` followed by 64 hex \
             characters (colons optional), as printed by the coordinator"
        );
    }
    Ok(format!("{FINGERPRINT_PREFIX}{hex}"))
}

// ---- internals ------------------------------------------------------------

/// The *ring* provider, used explicitly (never the process-wide default) so
/// this module does not depend on, or interfere with, global provider setup.
// rustls 0.23.48 deprecates the ring provider because it lacks post-quantum
// key exchange (X25519MLKEM768). We use it anyway: aws-lc-rs needs cmake to
// build. Revisit if harvest-now-decrypt-later matters for this LAN tool.
#[allow(deprecated)]
fn provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

fn fingerprint_of(cert: &CertificateDer<'_>) -> String {
    render_fingerprint(&Sha256::digest(cert.as_ref()).into())
}

fn render_fingerprint(digest: &[u8; 32]) -> String {
    let mut s = String::with_capacity(FINGERPRINT_PREFIX.len() + 64);
    s.push_str(FINGERPRINT_PREFIX);
    for b in digest {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

/// Input must come from [`parse_fingerprint`].
fn decode_fingerprint(normalised: &str) -> [u8; 32] {
    let hex = &normalised.as_bytes()[FINGERPRINT_PREFIX.len()..];
    let mut out = [0u8; 32];
    for (i, pair) in hex.as_chunks::<2>().0.iter().enumerate() {
        let pair = std::str::from_utf8(pair.as_slice()).expect("validated hex");
        out[i] = u8::from_str_radix(pair, 16).expect("validated hex");
    }
    out
}

/// Constant-time equality for fixed-size digests.
fn ct_eq(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let diff = a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y));
    std::hint::black_box(diff) == 0
}

/// Accepts exactly one end-entity certificate: the one whose SHA-256 equals
/// the pin. Handshake signatures are verified with the provider's
/// algorithms against that certificate, proving the server holds its key.
/// Names, validity dates and issuers are deliberately not consulted: the
/// pin is the whole trust decision, as with an SSH host key.
#[derive(Debug)]
struct PinnedVerifier {
    pin: [u8; 32],
    algorithms: WebPkiSupportedAlgorithms,
}

#[derive(Debug)]
struct PinMismatch {
    actual: String,
}

impl fmt::Display for PinMismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "certificate fingerprint {} is not the pinned one",
            self.actual
        )
    }
}

impl std::error::Error for PinMismatch {}

impl ServerCertVerifier for PinnedVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        let actual: [u8; 32] = Sha256::digest(end_entity.as_ref()).into();
        if ct_eq(&actual, &self.pin) {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(rustls::Error::InvalidCertificate(CertificateError::Other(
                OtherError(Arc::new(PinMismatch {
                    actual: render_fingerprint(&actual),
                })),
            )))
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

/// Extracts the presented fingerprint if `e` is our pin-mismatch rejection.
fn pin_mismatch(e: &io::Error) -> Option<String> {
    let inner = e.get_ref()?.downcast_ref::<rustls::Error>()?;
    match inner {
        rustls::Error::InvalidCertificate(CertificateError::Other(OtherError(other))) => other
            .downcast_ref::<PinMismatch>()
            .map(|m| m.actual.clone()),
        _ => None,
    }
}

fn peer_name(tcp: &TcpStream) -> String {
    tcp.peer_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|_| "peer".to_string())
}

fn exists(p: &Path) -> Result<bool> {
    p.try_exists()
        .with_context(|| format!("checking {}", p.display()))
}

fn create_identity(dir: &Path, cert_path: &Path, key_path: &Path) -> Result<()> {
    create_private_dir(dir)?;
    let generated = rcgen::generate_simple_self_signed(vec![CERT_NAME.to_string()])
        .context("generating coordinator certificate")?;
    let key_pem = generated.signing_key.serialize_pem();
    let cert_pem = generated.cert.pem();

    // Write both under temporary names, then rename into place, so a crash
    // mid-way never leaves a truncated file under the real name. The key is
    // renamed first: a crash between the renames leaves "key without cert",
    // which load_or_create reports instead of silently regenerating.
    let key_tmp = tmp_path(key_path);
    let cert_tmp = tmp_path(cert_path);
    write_new_file(&key_tmp, key_pem.as_bytes(), 0o600)?;
    write_new_file(&cert_tmp, cert_pem.as_bytes(), 0o644)?;
    fs::rename(&key_tmp, key_path).with_context(|| format!("installing {}", key_path.display()))?;
    fs::rename(&cert_tmp, cert_path)
        .with_context(|| format!("installing {}", cert_path.display()))?;
    tracing::info!(dir = %dir.display(), "generated new coordinator TLS identity");
    Ok(())
}

fn tmp_path(p: &Path) -> PathBuf {
    let mut s = p.as_os_str().to_owned();
    s.push(".tmp");
    PathBuf::from(s)
}

fn create_private_dir(dir: &Path) -> Result<()> {
    let mut b = fs::DirBuilder::new();
    b.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        b.mode(0o700);
    }
    b.create(dir)
        .with_context(|| format!("creating state directory {}", dir.display()))
}

/// Creates `path` (which must not exist; a stale leftover from a crash is
/// removed first) with `mode` applied at creation time on Unix, so the key
/// is never readable by others even briefly.
fn write_new_file(path: &Path, contents: &[u8], mode: u32) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e).with_context(|| format!("removing stale {}", path.display())),
    }
    let mut opts = fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(mode);
    }
    #[cfg(not(unix))]
    let _ = mode;
    let mut f = opts
        .open(path)
        .with_context(|| format!("creating {}", path.display()))?;
    f.write_all(contents)
        .and_then(|()| f.sync_all())
        .with_context(|| format!("writing {}", path.display()))
}

#[cfg(unix)]
fn warn_if_key_exposed(key_path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    if let Ok(meta) = fs::metadata(key_path) {
        let mode = meta.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            tracing::warn!(
                "{} is accessible by other users (mode {mode:o}); run `chmod 600` on it",
                key_path.display()
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{read_msg, write_msg, Msg, PROTOCOL_VERSION};
    use tokio::net::TcpListener;

    /// Unique scratch directory, removed on drop.
    struct TempDir(PathBuf);
    impl TempDir {
        fn new() -> Self {
            let p = std::env::temp_dir().join(format!(
                "cmesh-transport-test-{}",
                crate::protocol::generate_token()
            ));
            Self(p)
        }
    }
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn identity() -> (TempDir, ServerIdentity) {
        let dir = TempDir::new();
        let id = ServerIdentity::load_or_create(&dir.0).unwrap();
        (dir, id)
    }

    /// Listener whose single accepted connection goes through `accept_within`
    /// and, on success, answers one `HelloClient` with `Welcome`.
    async fn serve_once(
        id: &ServerIdentity,
        limit: Duration,
    ) -> (String, tokio::task::JoinHandle<Result<()>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let acceptor = id.acceptor();
        let task = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await?;
            let tls = accept_within(&acceptor, tcp, limit).await?;
            let (mut rd, mut wr) = tokio::io::split(tls);
            match read_msg(&mut rd).await? {
                Some(Msg::HelloClient { token, .. }) => {
                    assert_eq!(token, "secret");
                    let welcome = Msg::Welcome {
                        id: 7,
                        features: vec![],
                        session: None,
                    };
                    write_msg(&mut wr, &welcome).await?;
                }
                other => bail!("unexpected {other:?}"),
            }
            Ok(())
        });
        (addr, task)
    }

    fn transport_err(e: &anyhow::Error) -> &TransportError {
        e.downcast_ref::<TransportError>()
            .unwrap_or_else(|| panic!("not a TransportError: {e:#}"))
    }

    #[test]
    fn identity_is_created_then_reloaded() {
        let dir = TempDir::new();
        let a = ServerIdentity::load_or_create(&dir.0).unwrap();
        assert!(a.fingerprint().starts_with("sha256:"));
        assert_eq!(a.fingerprint().len(), 7 + 64);
        assert_eq!(parse_fingerprint(a.fingerprint()).unwrap(), a.fingerprint());
        let b = ServerIdentity::load_or_create(&dir.0).unwrap();
        assert_eq!(a.fingerprint(), b.fingerprint());
        assert!(!format!("{a:?}").contains("PRIVATE"));
    }

    #[cfg(unix)]
    #[test]
    fn key_file_is_private() {
        use std::os::unix::fs::PermissionsExt;
        let (dir, _id) = identity();
        let mode = fs::metadata(dir.0.join(KEY_FILE))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    #[test]
    fn corrupt_or_partial_identity_is_rejected() {
        let (dir, _id) = identity();
        let cert = dir.0.join(CERT_FILE);
        let key = dir.0.join(KEY_FILE);
        let good_cert = fs::read(&cert).unwrap();

        fs::write(&cert, b"not a certificate").unwrap();
        let e = ServerIdentity::load_or_create(&dir.0).unwrap_err();
        assert!(format!("{e:#}").contains("corrupt"), "{e:#}");

        // Certificate from a different identity: key no longer matches.
        let (other, _) = identity();
        fs::copy(other.0.join(CERT_FILE), &cert).unwrap();
        let e = ServerIdentity::load_or_create(&dir.0).unwrap_err();
        assert!(format!("{e:#}").contains("not a usable"), "{e:#}");

        fs::write(&cert, &good_cert).unwrap();
        fs::write(
            &key,
            b"-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n",
        )
        .unwrap();
        assert!(ServerIdentity::load_or_create(&dir.0).is_err());

        fs::remove_file(&key).unwrap();
        let e = ServerIdentity::load_or_create(&dir.0).unwrap_err();
        assert!(format!("{e:#}").contains("incomplete"), "{e:#}");
        // The surviving certificate must not have been replaced.
        assert_eq!(fs::read(&cert).unwrap(), good_cert);
    }

    #[tokio::test]
    async fn pinned_client_round_trips_messages() {
        let (_dir, id) = identity();
        let (addr, server) = serve_once(&id, HANDSHAKE_TIMEOUT).await;
        // Exercise pin normalisation: upper case with colons.
        let hex = &id.fingerprint()[7..];
        let pin: String = hex
            .to_uppercase()
            .as_bytes()
            .chunks(2)
            .map(|c| std::str::from_utf8(c).unwrap())
            .collect::<Vec<_>>()
            .join(":");
        let tls = connect(&addr, &pin).await.unwrap();
        let (mut rd, mut wr) = tokio::io::split(tls);
        let hello = Msg::HelloClient {
            version: PROTOCOL_VERSION,
            token: "secret".into(),
        };
        write_msg(&mut wr, &hello).await.unwrap();
        match read_msg(&mut rd).await.unwrap() {
            Some(Msg::Welcome { id, .. }) => assert_eq!(id, 7),
            other => panic!("unexpected {other:?}"),
        }
        server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn wrong_pin_is_a_fingerprint_mismatch() {
        let (_dir, id) = identity();
        let (addr, server) = serve_once(&id, HANDSHAKE_TIMEOUT).await;
        let wrong = format!("sha256:{}", "ab".repeat(32));
        let e = connect(&addr, &wrong).await.unwrap_err();
        match transport_err(&e) {
            TransportError::FingerprintMismatch { expected, actual } => {
                assert_eq!(expected, &wrong);
                assert_eq!(actual, id.fingerprint());
            }
            other => panic!("expected mismatch, got {other:?}"),
        }
        assert!(e.to_string().contains("man-in-the-middle"));
        // The server side sees the client abort the handshake.
        assert!(server.await.unwrap().is_err());
    }

    #[tokio::test]
    async fn impostor_server_with_fresh_identity_is_rejected() {
        let (_dir, real) = identity();
        let (_dir2, impostor) = identity();
        assert_ne!(real.fingerprint(), impostor.fingerprint());
        let (addr, _server) = serve_once(&impostor, HANDSHAKE_TIMEOUT).await;
        let e = connect(&addr, real.fingerprint()).await.unwrap_err();
        assert!(
            matches!(
                transport_err(&e),
                TransportError::FingerprintMismatch { actual, .. } if actual == impostor.fingerprint()
            ),
            "{e:#}"
        );
    }

    #[tokio::test]
    async fn plaintext_client_is_rejected_promptly() {
        let (_dir, id) = identity();
        let (addr, server) = serve_once(&id, HANDSHAKE_TIMEOUT).await;
        let mut tcp = TcpStream::connect(&addr).await.unwrap();
        let hello = Msg::HelloClient {
            version: PROTOCOL_VERSION,
            token: "secret".into(),
        };
        // An old plaintext client speaking the bare frame protocol.
        let _ = write_msg(&mut tcp, &hello).await;
        let started = std::time::Instant::now();
        let e = tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("server must not hang on a plaintext client")
            .unwrap()
            .unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(
            matches!(transport_err(&e), TransportError::Handshake { .. }),
            "{e:#}"
        );
        // And the plaintext client never gets a Welcome.
        assert!(!matches!(
            read_msg(&mut tcp).await,
            Ok(Some(Msg::Welcome { .. }))
        ));
    }

    #[tokio::test]
    async fn silent_client_hits_handshake_timeout() {
        let (_dir, id) = identity();
        let limit = Duration::from_millis(300);
        let (addr, server) = serve_once(&id, limit).await;
        let _tcp = TcpStream::connect(&addr).await.unwrap(); // says nothing
        let e = tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("handshake timeout must fire")
            .unwrap()
            .unwrap_err();
        assert!(
            matches!(transport_err(&e), TransportError::HandshakeTimeout { .. }),
            "{e:#}"
        );
    }

    #[tokio::test]
    async fn unreachable_coordinator_is_reported_as_such() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        drop(listener);
        let pin = format!("sha256:{}", "00".repeat(32));
        let e = connect(&addr, &pin).await.unwrap_err();
        assert!(
            matches!(transport_err(&e), TransportError::Unreachable { .. }),
            "{e:#}"
        );
        assert!(e.to_string().starts_with("cannot reach coordinator"));
    }

    #[tokio::test]
    async fn bad_pin_is_rejected_before_connecting() {
        let e = connect("127.0.0.1:1", "sha256:abc").await.unwrap_err();
        assert!(e.downcast_ref::<TransportError>().is_none());
        assert!(e.to_string().contains("invalid coordinator fingerprint"));
    }

    #[test]
    fn parse_fingerprint_normalises_and_validates() {
        let lower = format!("sha256:{}", "0123456789abcdef".repeat(4));
        assert_eq!(parse_fingerprint(&lower).unwrap(), lower);
        assert_eq!(parse_fingerprint(&lower.to_uppercase()).unwrap(), lower);
        assert_eq!(parse_fingerprint(&lower[7..]).unwrap(), lower);
        let colons = lower.as_bytes()[7..]
            .chunks(2)
            .map(|c| std::str::from_utf8(c).unwrap().to_uppercase())
            .collect::<Vec<_>>()
            .join(":");
        assert_eq!(parse_fingerprint(&colons).unwrap(), lower);
        assert_eq!(
            parse_fingerprint(&format!("SHA256:{colons}")).unwrap(),
            lower
        );
        assert_eq!(parse_fingerprint(&format!("  {lower}\n")).unwrap(), lower);

        assert!(parse_fingerprint("").is_err());
        assert!(parse_fingerprint("sha256:").is_err());
        assert!(parse_fingerprint(&lower[..lower.len() - 1]).is_err()); // 63 hex
        assert!(parse_fingerprint(&format!("{lower}0")).is_err()); // 65 hex
        assert!(parse_fingerprint(&format!("sha256:{}", "g".repeat(64))).is_err());
        assert!(parse_fingerprint(&format!("md5:{}", &lower[7..])).is_err());
    }

    #[test]
    fn fingerprint_hex_round_trips() {
        let digest: [u8; 32] = std::array::from_fn(|i| (i * 7) as u8);
        let s = render_fingerprint(&digest);
        assert_eq!(decode_fingerprint(&s), digest);
        assert!(ct_eq(&digest, &digest));
        let mut other = digest;
        other[31] ^= 1;
        assert!(!ct_eq(&digest, &other));
    }
}
