//! SHA-256 content digests.
//!
//! A [`Digest`] is always rendered as `sha256:` followed by exactly 64
//! lowercase hex characters. Parsing is strict: no uppercase, no whitespace,
//! no other algorithm prefix, no short forms. Two digests are equal iff the
//! content is byte-for-byte equal (modulo SHA-256 collisions).
//!
//! Hashing helpers stream with a fixed buffer of [`IO_BUF_SIZE`] bytes and
//! never hold a whole file in memory.

use std::fmt;
use std::io::{self, Read};
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest as _, Sha256};
use tokio::io::{AsyncRead, AsyncReadExt};

use super::error::{ArtifactError, Result};

/// Size of every streaming I/O buffer in this module (64 KiB). Ingest,
/// verification, staging and hashing never request more than this many
/// bytes from a reader in one call.
pub const IO_BUF_SIZE: usize = 64 * 1024;

const PREFIX: &str = "sha256:";

/// A SHA-256 digest identifying a blob (or a manifest) by content.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Digest([u8; 32]);

impl Digest {
    /// Wraps raw digest bytes.
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Digest(bytes)
    }

    /// The raw 32 bytes.
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Digest of an in-memory byte slice.
    pub fn of_bytes(data: &[u8]) -> Self {
        Digest(Sha256::digest(data).into())
    }

    /// The 64-character lowercase hex form, without the `sha256:` prefix.
    pub fn hex(&self) -> String {
        let mut s = String::with_capacity(64);
        for b in self.0 {
            s.push(char::from_digit((b >> 4) as u32, 16).unwrap());
            s.push(char::from_digit((b & 0xf) as u32, 16).unwrap());
        }
        s
    }

    /// Parses the bare 64-character lowercase hex form (no prefix).
    pub fn from_hex(hex: &str) -> Result<Self> {
        let bytes = hex.as_bytes();
        if bytes.len() != 64 {
            return Err(ArtifactError::InvalidDigest(hex.chars().take(80).collect()));
        }
        let mut out = [0u8; 32];
        for (i, pair) in bytes.as_chunks::<2>().0.iter().enumerate() {
            let hi = lower_hex_value(pair[0]);
            let lo = lower_hex_value(pair[1]);
            match (hi, lo) {
                (Some(h), Some(l)) => out[i] = (h << 4) | l,
                _ => return Err(ArtifactError::InvalidDigest(hex.to_string())),
            }
        }
        Ok(Digest(out))
    }

    /// Strictly parses `sha256:<64 lowercase hex>`.
    pub fn parse(s: &str) -> Result<Self> {
        let Some(hex) = s.strip_prefix(PREFIX) else {
            return Err(ArtifactError::InvalidDigest(s.chars().take(80).collect()));
        };
        Digest::from_hex(hex)
            .map_err(|_| ArtifactError::InvalidDigest(s.chars().take(80).collect()))
    }
}

fn lower_hex_value(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        _ => None,
    }
}

impl fmt::Display for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{PREFIX}{}", self.hex())
    }
}

impl fmt::Debug for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl FromStr for Digest {
    type Err = ArtifactError;
    fn from_str(s: &str) -> Result<Self> {
        Digest::parse(s)
    }
}

impl Serialize for Digest {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Digest {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let s = <std::borrow::Cow<'de, str>>::deserialize(d)?;
        Digest::parse(&s).map_err(serde::de::Error::custom)
    }
}

/// Incremental SHA-256 hasher that also counts bytes.
#[derive(Clone, Default)]
pub struct Hasher {
    inner: Sha256,
    len: u64,
}

impl Hasher {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn update(&mut self, data: &[u8]) {
        self.inner.update(data);
        self.len += data.len() as u64;
    }

    /// Bytes hashed so far.
    pub fn len(&self) -> u64 {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn finish(self) -> (Digest, u64) {
        (Digest(self.inner.finalize().into()), self.len)
    }
}

/// Streams `reader` to the end and returns its digest and length, using one
/// [`IO_BUF_SIZE`] buffer.
pub fn hash_reader<R: Read>(mut reader: R) -> io::Result<(Digest, u64)> {
    let mut buf = vec![0u8; IO_BUF_SIZE];
    let mut h = Hasher::new();
    loop {
        let n = match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        h.update(&buf[..n]);
    }
    Ok(h.finish())
}

/// Async counterpart of [`hash_reader`].
pub async fn hash_async_reader<R: AsyncRead + Unpin>(mut reader: R) -> io::Result<(Digest, u64)> {
    let mut buf = vec![0u8; IO_BUF_SIZE];
    let mut h = Hasher::new();
    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    Ok(h.finish())
}

#[cfg(test)]
mod tests {
    use super::*;

    const EMPTY: &str = "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    #[test]
    fn known_vectors() {
        assert_eq!(Digest::of_bytes(b"").to_string(), EMPTY);
        assert_eq!(
            Digest::of_bytes(b"abc").to_string(),
            "sha256:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn parse_roundtrip() {
        let d = Digest::of_bytes(b"hello");
        assert_eq!(Digest::parse(&d.to_string()).unwrap(), d);
        assert_eq!(d.to_string().parse::<Digest>().unwrap(), d);
        assert_eq!(Digest::from_hex(&d.hex()).unwrap(), d);
        let json = serde_json::to_string(&d).unwrap();
        assert_eq!(json, format!("\"{d}\""));
        assert_eq!(serde_json::from_str::<Digest>(&json).unwrap(), d);
    }

    #[test]
    fn parse_is_strict() {
        let hex = &EMPTY[7..];
        let bad = [
            String::new(),
            hex.to_string(),                          // no prefix
            format!("SHA256:{hex}"),                  // prefix case
            format!("sha512:{hex}"),                  // other algorithm
            format!("sha256:{}", hex.to_uppercase()), // uppercase hex
            format!("sha256:{}", &hex[..63]),         // short
            format!("sha256:{hex}0"),                 // long
            format!(" sha256:{hex}"),                 // whitespace
            format!("sha256:{hex}\n"),
            format!("sha256:{}g", &hex[..63]), // non-hex
            format!("sha256:{}é", &hex[..62]), // non-ASCII, 64 bytes
            "sha256:".to_string(),
        ];
        for b in bad {
            assert!(Digest::parse(&b).is_err(), "accepted {b:?}");
            assert!(serde_json::from_str::<Digest>(&format!("{b:?}")).is_err());
        }
        assert!(Digest::parse(EMPTY).is_ok());
    }

    #[test]
    fn streaming_hash_matches_one_shot() {
        let data: Vec<u8> = (0..(3 * IO_BUF_SIZE + 17))
            .map(|i| (i * 31) as u8)
            .collect();
        let (d, n) = hash_reader(&data[..]).unwrap();
        assert_eq!(n, data.len() as u64);
        assert_eq!(d, Digest::of_bytes(&data));
    }

    #[tokio::test]
    async fn async_hash_matches_one_shot() {
        let data: Vec<u8> = (0..(2 * IO_BUF_SIZE + 5)).map(|i| (i * 7) as u8).collect();
        let (d, n) = hash_async_reader(&data[..]).await.unwrap();
        assert_eq!(n, data.len() as u64);
        assert_eq!(d, Digest::of_bytes(&data));
    }
}
