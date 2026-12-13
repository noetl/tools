//! TLS for Postgres connections: libpq-style `sslmode` on top of rustls.
//!
//! Used by the `postgres` tool's connection pools and by the Postgres side of
//! the `transfer` tool.
//!
//! # Inputs
//!
//! Four libpq parameters are understood, from any of three places:
//!
//! * `PostgresConfig` fields `sslmode`, `sslrootcert`, `sslcert`, `sslkey`
//!   (and the same keys in a `transfer` endpoint's alias-injected fields);
//! * URL query parameters: `postgresql://u@h/db?sslmode=verify-full&sslrootcert=/ca.pem`;
//! * key=value DSN words: `host=h dbname=db sslmode=verify-full sslrootcert=/ca.pem`.
//!
//! Explicit config fields override the connection string.  The four keys are
//! stripped from the string before it reaches tokio-postgres (whose own parser
//! rejects `verify-ca` / `verify-full` and does not know `sslrootcert` & co.).
//! In `transfer` the alias-injected fields count as explicit: they override a
//! literal `connection` string's own TLS keys, even when that makes the
//! connection less strict (e.g. an alias `sslmode=require` replaces the
//! string's `verify-full`).
//!
//! # `sslmode` semantics
//!
//! | sslmode       | TLS                          | server certificate check            |
//! |---------------|------------------------------|-------------------------------------|
//! | *(not given)* | **never** (plaintext)        | -                                   |
//! | `disable`     | never                        | -                                   |
//! | `allow`       | treated as `prefer`          | none (`sslrootcert` file ignored)   |
//! | `prefer`      | if the server offers it      | none (`sslrootcert` file ignored)   |
//! | `require`     | always                       | none (`verify-ca` if `sslrootcert` is a file) |
//! | `verify-ca`   | always                       | chain to an `sslrootcert` file root, any hostname |
//! | `verify-full` | always                       | chain + hostname (SAN)              |
//!
//! *Default*: when `sslmode` is given nowhere the connection stays plaintext,
//! exactly as before TLS support existed (libpq would default to `prefer`).
//! The one exception mirrors libpq: `sslrootcert=system` without an `sslmode`
//! means `verify-full`.
//!
//! `allow` (libpq: plaintext first, TLS only if the server insists) cannot be
//! expressed with tokio-postgres, so it is treated as `prefer`, which connects
//! in every case `allow` does.  As in tokio-postgres, `prefer` falls back to
//! plaintext only when the server declines TLS, not after a failed handshake.
//! `prefer` / `allow` never verify the server, even with an `sslrootcert`
//! file (libpq would verify against it when the file exists); use `require`
//! or stricter to have it checked.
//!
//! *Host name*: TLS needs a `host` name (for SNI and `verify-full`).
//! For a `hostaddr`-only target the TLS handshake fails (there is no server
//! name), so with any mode that ends up negotiating TLS give `host` as well
//! (`hostaddr` then only picks the address to connect to).  Plaintext modes
//! are unaffected.
//!
//! Rejected as configuration errors (as libpq does, or stricter):
//!
//! * an `sslmode` key present with an empty value;
//! * `verify-ca` without an `sslrootcert` *file* (system roots would accept
//!   any publicly trusted certificate for any host);
//! * `sslrootcert=system` with any mode other than `verify-full`;
//! * `sslrootcert` (a file), `sslcert` or `sslkey` with no `sslmode` at all,
//!   which would otherwise silently connect in plaintext.
//!
//! *Roots*: the PEM file named by `sslrootcert`; for `verify-full` without it
//! (or with the literal `system`), the bundled webpki roots plus the OS native
//! store, loaded once per process.
//! *Client certificate*: `sslcert` + `sslkey` (PEM; PKCS#1 RSA, PKCS#8 or SEC1
//! EC keys), both or neither.
//!
//! *Rotation*: certificate and key files are read when a connector is built,
//! i.e. when the `postgres` tool creates a pool (pools are keyed by file
//! *path*), and per connection in `transfer`.  A rotated file is therefore
//! picked up by the `postgres` tool only once its pool is recreated: after
//! `PostgresTool::clear_pools`, LRU / idle-TTL eviction
//! (`PostgresTool::with_pool_cache`) or a restart.
//!
//! The crypto provider is rustls' `ring`, passed explicitly, so nothing depends
//! on (or panics over) a process-default provider.  Error messages carry file
//! paths and TLS reasons, never passwords or connection strings.

use std::sync::{Arc, OnceLock};

use percent_encoding::{percent_decode_str, utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::{verify_server_cert_signed_by_trust_anchor, WebPkiServerVerifier};
use rustls::crypto::{verify_tls12_signature, verify_tls13_signature, CryptoProvider};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::server::ParsedCertificate;
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};
use sha2::{Digest, Sha256};
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::error::ToolError;

/// The TLS connector type every Postgres connection in this crate uses (also
/// for `sslmode=disable`, where tokio-postgres never invokes it).
pub(crate) type PgTls = MakeRustlsConnect;

/// libpq `sslmode`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum SslMode {
    Disable,
    Allow,
    Prefer,
    Require,
    VerifyCa,
    VerifyFull,
}

impl SslMode {
    /// Parse a libpq `sslmode` value (case-insensitive).
    pub(crate) fn parse(value: &str) -> Result<Self, ToolError> {
        match value.trim().to_ascii_lowercase().as_str() {
            "disable" => Ok(Self::Disable),
            "allow" => Ok(Self::Allow),
            "prefer" => Ok(Self::Prefer),
            "require" => Ok(Self::Require),
            "verify-ca" => Ok(Self::VerifyCa),
            "verify-full" => Ok(Self::VerifyFull),
            _ => {
                let shown: String = value.chars().take(32).collect();
                Err(ToolError::Configuration(format!(
                    "Unsupported Postgres sslmode {shown:?}: expected one of disable, allow, \
                     prefer, require, verify-ca, verify-full"
                )))
            }
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Disable => "disable",
            Self::Allow => "allow",
            Self::Prefer => "prefer",
            Self::Require => "require",
            Self::VerifyCa => "verify-ca",
            Self::VerifyFull => "verify-full",
        }
    }
}

/// Raw TLS parameters as written by the user (unvalidated).  `None` and blank
/// values mean "not given", except that a blank `sslmode` taken from a
/// connection string is rejected by [`ResolvedTls::resolve`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct PgTlsOptions {
    pub sslmode: Option<String>,
    pub sslrootcert: Option<String>,
    pub sslcert: Option<String>,
    pub sslkey: Option<String>,
}

impl PgTlsOptions {
    fn slot(&mut self, key: &str) -> Option<&mut Option<String>> {
        match key {
            "sslmode" => Some(&mut self.sslmode),
            "sslrootcert" => Some(&mut self.sslrootcert),
            "sslcert" => Some(&mut self.sslcert),
            "sslkey" => Some(&mut self.sslkey),
            _ => None,
        }
    }

    fn pairs(&self) -> [(&'static str, Option<&str>); 4] {
        fn v(o: &Option<String>) -> Option<&str> {
            o.as_deref().filter(|s| !s.trim().is_empty())
        }
        [
            ("sslmode", v(&self.sslmode)),
            ("sslrootcert", v(&self.sslrootcert)),
            ("sslcert", v(&self.sslcert)),
            ("sslkey", v(&self.sslkey)),
        ]
    }
}

/// Characters percent-encoded in URL components: everything except RFC 3986
/// unreserved characters.
const COMPONENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// Percent-encode one URL component (user, password, host, database, query
/// value) so `@ / : ? # &` and friends survive tokio-postgres' URL parser.
pub(crate) fn encode_component(s: &str) -> String {
    utf8_percent_encode(s, COMPONENT).to_string()
}

/// Build `postgresql://user[:password]@host:port/database` from components,
/// percent-encoding each one.  An empty password is omitted.  `host` may be a
/// comma-separated list (`h1,h2`): each host is encoded on its own and gets
/// `port`, giving `h1:port,h2:port`.  A bracketed IPv6 host (`[::1]`) loses
/// its brackets first, so it is encoded exactly like the bare `::1`.
pub(crate) fn component_url(
    user: &str,
    password: &str,
    host: &str,
    port: u64,
    database: &str,
) -> String {
    let creds = if password.is_empty() {
        encode_component(user)
    } else {
        format!("{}:{}", encode_component(user), encode_component(password))
    };
    let hosts: Vec<String> = host
        .split(',')
        .map(|h| {
            let h = h.trim();
            let h = h
                .strip_prefix('[')
                .and_then(|r| r.strip_suffix(']'))
                .unwrap_or(h);
            format!("{}:{port}", encode_component(h))
        })
        .collect();
    format!(
        "postgresql://{creds}@{}/{}",
        hosts.join(","),
        encode_component(database)
    )
}

fn url_prefix_len(conn: &str) -> Option<usize> {
    ["postgresql://", "postgres://"]
        .iter()
        .find(|p| conn.starts_with(**p))
        .map(|p| p.len())
}

/// Byte index of the `?` that starts a URL's query string, located the way
/// tokio-postgres does (credentials run to the first `@`).
fn url_query_start(conn: &str, prefix_len: usize) -> Option<usize> {
    let rest = &conn[prefix_len..];
    let after_creds = rest.find('@').map(|i| i + 1).unwrap_or(0);
    rest[after_creds..]
        .find('?')
        .map(|i| prefix_len + after_creds + i)
}

fn decode(s: &str) -> Result<String, ToolError> {
    percent_decode_str(s)
        .decode_utf8()
        .map(|c| c.into_owned())
        .map_err(|_| {
            ToolError::Configuration(
                "Invalid percent-encoding in a Postgres connection parameter".to_string(),
            )
        })
}

/// One `key = value` word of a key=value DSN, with its byte span.
struct DsnWord {
    key: String,
    value: String,
    start: usize,
    end: usize,
}

/// Tokenise a key=value DSN with tokio-postgres' rules (whitespace-separated,
/// optional spaces around `=`, single-quoted values, backslash escapes).
/// `None` when malformed (rejected by [`split_ssl_params`]).
fn dsn_words(s: &str) -> Option<Vec<DsnWord>> {
    let b: Vec<(usize, char)> = s.char_indices().collect();
    let at = |i: usize| b.get(i).map(|&(_, c)| c);
    let pos = |i: usize| b.get(i).map(|&(p, _)| p).unwrap_or(s.len());
    let mut words = Vec::new();
    let mut i = 0;
    loop {
        while at(i).is_some_and(char::is_whitespace) {
            i += 1;
        }
        if at(i).is_none() {
            return Some(words);
        }
        let start = i;
        while at(i).is_some_and(|c| !c.is_whitespace() && c != '=') {
            i += 1;
        }
        if i == start {
            return None;
        }
        let key: String = b[start..i].iter().map(|&(_, c)| c).collect();
        while at(i).is_some_and(char::is_whitespace) {
            i += 1;
        }
        if at(i) != Some('=') {
            return None;
        }
        i += 1;
        while at(i).is_some_and(char::is_whitespace) {
            i += 1;
        }
        let mut value = String::new();
        if at(i) == Some('\'') {
            i += 1;
            loop {
                match at(i)? {
                    '\'' => {
                        i += 1;
                        break;
                    }
                    '\\' => {
                        value.push(at(i + 1)?);
                        i += 2;
                    }
                    c => {
                        value.push(c);
                        i += 1;
                    }
                }
            }
        } else {
            while let Some(c) = at(i).filter(|c| !c.is_whitespace()) {
                if c == '\\' {
                    if let Some(n) = at(i + 1) {
                        value.push(n);
                    }
                    i += 2;
                } else {
                    value.push(c);
                    i += 1;
                }
            }
            if value.is_empty() {
                return None;
            }
        }
        words.push(DsnWord {
            key,
            value,
            start: pos(start),
            end: pos(i),
        });
    }
}

/// Split the TLS parameters out of a connection string (URL or key=value DSN).
/// Returns the string without them, plus their values (a later occurrence of
/// a key wins over an earlier one).
pub(crate) fn split_ssl_params(conn: &str) -> Result<(String, PgTlsOptions), ToolError> {
    let mut opts = PgTlsOptions::default();
    if let Some(prefix_len) = url_prefix_len(conn) {
        let Some(q) = url_query_start(conn, prefix_len) else {
            return Ok((conn.to_string(), opts));
        };
        let mut kept = Vec::new();
        for pair in conn[q + 1..].split('&').filter(|p| !p.is_empty()) {
            let handled = match pair.split_once('=') {
                Some((k, v)) => match opts.slot(&decode(k)?) {
                    Some(slot) => {
                        *slot = Some(decode(v)?);
                        true
                    }
                    None => false,
                },
                None => false,
            };
            if !handled {
                kept.push(pair);
            }
        }
        let mut out = conn[..q].to_string();
        if !kept.is_empty() {
            out.push('?');
            out.push_str(&kept.join("&"));
        }
        return Ok((out, opts));
    }
    // No passthrough: TLS keys in an unparsable string must not be ignored,
    // and the error must not echo the string (it may hold a password).
    let Some(words) = dsn_words(conn) else {
        return Err(ToolError::Configuration(
            "malformed key=value connection string".to_string(),
        ));
    };
    let mut kept = Vec::new();
    for w in &words {
        match opts.slot(&w.key) {
            Some(slot) => *slot = Some(w.value.clone()),
            None => kept.push(&conn[w.start..w.end]),
        }
    }
    Ok((kept.join(" "), opts))
}

/// Append TLS parameters to a connection string so they override any already
/// in it (see [`split_ssl_params`]: the later occurrence wins).
///
/// Fails closed (a `Configuration` error that does not echo the string) when
/// the appended parameters would not survive parsing: a key=value string that
/// is malformed on its own (e.g. a dangling `password=` would take the
/// appended `sslmode='require'` as its value) or that ends in an unpaired
/// backslash (which would escape the separating space).  As a final guard the
/// result is split again and every appended value must read back unchanged.
pub(crate) fn append_ssl_params(conn: &str, opts: &PgTlsOptions) -> Result<String, ToolError> {
    if opts.pairs().iter().all(|(_, v)| v.is_none()) {
        return Ok(conn.to_string());
    }
    let url = url_prefix_len(conn);
    if url.is_none() {
        let trailing_backslashes = conn.chars().rev().take_while(|&c| c == '\\').count();
        if trailing_backslashes % 2 == 1 {
            return Err(ToolError::Configuration(
                "key=value connection string ends with a backslash; quote the last value"
                    .to_string(),
            ));
        }
        if dsn_words(conn).is_none() {
            return Err(ToolError::Configuration(
                "malformed key=value connection string".to_string(),
            ));
        }
    }
    let mut out = conn.to_string();
    let mut has_query = url.and_then(|p| url_query_start(conn, p)).is_some();
    for (key, value) in opts.pairs() {
        let Some(value) = value else { continue };
        if url.is_some() {
            out.push(if has_query { '&' } else { '?' });
            has_query = true;
            out.push_str(&format!("{key}={}", encode_component(value)));
        } else {
            let escaped = value.replace('\\', "\\\\").replace('\'', "\\'");
            if !out.trim().is_empty() {
                out.push(' ');
            }
            out.push_str(&format!("{key}='{escaped}'"));
        }
    }
    let (_, back) = split_ssl_params(&out)?;
    for ((key, want), (_, got)) in opts.pairs().iter().zip(back.pairs().iter()) {
        if want.is_some() && want != got {
            return Err(ToolError::Configuration(format!(
                "connection string would drop the {key} parameter"
            )));
        }
    }
    Ok(out)
}

/// Where trusted roots come from.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum RootSource {
    /// Bundled webpki roots + the OS native store.
    System,
    /// A PEM bundle on disk.
    File(String),
}

/// Validated TLS settings for one connection target.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct ResolvedTls {
    /// Effective mode (`require` + root file is already `verify-ca`).
    pub mode: SslMode,
    pub roots: RootSource,
    /// `(sslcert, sslkey)` paths.
    pub client_cert: Option<(String, String)>,
}

impl ResolvedTls {
    pub(crate) fn resolve(opts: &PgTlsOptions) -> Result<Self, ToolError> {
        let config_err = |msg: String| Err(ToolError::Configuration(msg));
        if opts.sslmode.as_deref().is_some_and(|m| m.trim().is_empty()) {
            return config_err(
                "Postgres sslmode is empty: give one of disable, allow, prefer, require, \
                 verify-ca, verify-full, or leave the key out"
                    .to_string(),
            );
        }
        let [(_, mode), (_, rootcert), (_, cert), (_, key)] = opts.pairs();
        let system = rootcert.map(str::trim) == Some("system");
        let roots = match rootcert.map(str::trim) {
            None | Some("system") => RootSource::System,
            Some(path) => RootSource::File(path.to_string()),
        };
        let mode = match mode {
            Some(m) => SslMode::parse(m)?,
            None if system => SslMode::VerifyFull,
            None if rootcert.is_some() || cert.is_some() || key.is_some() => {
                return config_err(
                    "Postgres sslrootcert / sslcert / sslkey are set but sslmode is not: \
                     set sslmode (e.g. verify-full) to use TLS, or remove them"
                        .to_string(),
                );
            }
            None => SslMode::Disable,
        };
        if mode == SslMode::VerifyCa && !matches!(roots, RootSource::File(_)) {
            return config_err(
                "Postgres sslmode=verify-ca requires sslrootcert=<file>; use verify-full \
                 with sslrootcert=system"
                    .to_string(),
            );
        }
        if system && mode != SslMode::VerifyFull {
            return config_err(format!(
                "Postgres sslrootcert=system requires sslmode=verify-full, not {}",
                mode.as_str()
            ));
        }
        let mode = match (mode, &roots) {
            // libpq: `require` with a root file behaves like `verify-ca`.
            (SslMode::Require, RootSource::File(_)) => SslMode::VerifyCa,
            (SslMode::Allow, _) => SslMode::Prefer,
            (m, _) => m,
        };
        let client_cert = match (cert, key) {
            (Some(c), Some(k)) => Some((c.to_string(), k.to_string())),
            (None, None) => None,
            _ => {
                return Err(ToolError::Configuration(
                    "Postgres sslcert and sslkey must be given together".to_string(),
                ))
            }
        };
        Ok(Self {
            mode,
            roots,
            client_cert,
        })
    }

    fn tokio_ssl_mode(&self) -> tokio_postgres::config::SslMode {
        use tokio_postgres::config::SslMode as T;
        match self.mode {
            SslMode::Disable => T::Disable,
            SslMode::Allow | SslMode::Prefer => T::Prefer,
            SslMode::Require | SslMode::VerifyCa | SslMode::VerifyFull => T::Require,
        }
    }

    /// The server-certificate verifier for this mode (reads the root file for
    /// `verify-ca` / `verify-full`).
    fn server_verifier(
        &self,
        provider: Arc<CryptoProvider>,
    ) -> Result<Arc<dyn ServerCertVerifier>, ToolError> {
        Ok(match self.mode {
            SslMode::Disable | SslMode::Allow | SslMode::Prefer | SslMode::Require => {
                Arc::new(NoServerVerification(provider))
            }
            SslMode::VerifyCa => Arc::new(ChainOnlyVerifier {
                roots: load_roots(&self.roots)?,
                provider,
            }),
            SslMode::VerifyFull => {
                WebPkiServerVerifier::builder_with_provider(load_roots(&self.roots)?, provider)
                    .build()
                    .map_err(|e| {
                        ToolError::Configuration(format!("Postgres TLS setup failed: {e}"))
                    })?
            }
        })
    }

    /// Build the rustls connector (reads root / client-certificate files).
    pub(crate) fn connector(&self) -> Result<PgTls, ToolError> {
        Ok(MakeRustlsConnect::new(self.client_config()?))
    }

    /// The rustls client config behind [`Self::connector`].  Offers ALPN
    /// `postgresql` as libpq 17 does: required by PostgreSQL 17 servers for
    /// `sslnegotiation=direct`, ignored by older servers.  A TLS-terminating
    /// proxy that enforces other ALPN protocols may refuse the handshake, as it
    /// would for libpq 17.
    fn client_config(&self) -> Result<ClientConfig, ToolError> {
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let builder = ClientConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(|e| ToolError::Configuration(format!("Postgres TLS setup failed: {e}")))?;
        let builder = builder
            .dangerous()
            .with_custom_certificate_verifier(self.server_verifier(provider)?);
        let mut config = match (&self.client_cert, self.mode) {
            (_, SslMode::Disable) | (None, _) => builder.with_no_client_auth(),
            (Some((cert, key)), _) => {
                let certs = CertificateDer::pem_file_iter(cert)
                    .and_then(|it| it.collect::<Result<Vec<_>, _>>())
                    .map_err(|e| {
                        ToolError::Configuration(format!(
                            "Failed to read Postgres sslcert {cert:?}: {e}"
                        ))
                    })?;
                let key_der = PrivateKeyDer::from_pem_file(key).map_err(|e| {
                    ToolError::Configuration(format!("Failed to read Postgres sslkey {key:?}: {e}"))
                })?;
                builder.with_client_auth_cert(certs, key_der).map_err(|e| {
                    ToolError::Configuration(format!("Invalid Postgres client certificate: {e}"))
                })?
            }
        };
        config.alpn_protocols = vec![b"postgresql".to_vec()];
        Ok(config)
    }
}

/// Bundled webpki roots + the OS native store, loaded once per process
/// (reading the OS store can be slow).
fn system_roots() -> Arc<RootCertStore> {
    static SYSTEM_ROOTS: OnceLock<Arc<RootCertStore>> = OnceLock::new();
    SYSTEM_ROOTS
        .get_or_init(|| {
            let mut roots = RootCertStore {
                roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
            };
            let native = rustls_native_certs::load_native_certs();
            if !native.errors.is_empty() {
                tracing::debug!(
                    errors = native.errors.len(),
                    "postgres TLS: some native root certificates could not be loaded"
                );
            }
            roots.add_parsable_certificates(native.certs);
            Arc::new(roots)
        })
        .clone()
}

fn load_roots(source: &RootSource) -> Result<Arc<RootCertStore>, ToolError> {
    match source {
        RootSource::File(path) => {
            let certs = CertificateDer::pem_file_iter(path)
                .and_then(|it| it.collect::<Result<Vec<_>, _>>())
                .map_err(|e| {
                    ToolError::Configuration(format!(
                        "Failed to read Postgres sslrootcert {path:?}: {e}"
                    ))
                })?;
            let mut roots = RootCertStore::empty();
            let (added, _) = roots.add_parsable_certificates(certs);
            if added == 0 {
                return Err(ToolError::Configuration(format!(
                    "Postgres sslrootcert {path:?} contains no usable certificate"
                )));
            }
            Ok(Arc::new(roots))
        }
        RootSource::System => Ok(system_roots()),
    }
}

/// Random per-process salt for [`PgTarget::pool_key`].
fn pool_key_salt() -> &'static [u8; 32] {
    static SALT: OnceLock<[u8; 32]> = OnceLock::new();
    SALT.get_or_init(|| {
        let mut salt = [0u8; 32];
        if getrandom::getrandom(&mut salt).is_err() {
            // Fallback: std's RandomState keys come from OS randomness.
            use std::hash::{BuildHasher, Hasher};
            for (i, chunk) in salt.chunks_mut(8).enumerate() {
                let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
                hasher.write_usize(i);
                chunk.copy_from_slice(&hasher.finish().to_le_bytes());
            }
        }
        salt
    })
}

/// A parsed connection target: tokio-postgres config (TLS keys stripped,
/// `ssl_mode` set) plus the validated TLS settings.
#[derive(Debug, Clone)]
pub(crate) struct PgTarget {
    pub config: tokio_postgres::Config,
    pub tls: ResolvedTls,
}

impl PgTarget {
    /// Parse a connection string (URL or key=value).  No file or network IO.
    pub(crate) fn parse(conn: &str) -> Result<Self, ToolError> {
        let (stripped, opts) = split_ssl_params(conn)?;
        let tls = ResolvedTls::resolve(&opts)?;
        // tokio-postgres' parse errors name the option, never its value.
        let mut config: tokio_postgres::Config = stripped.parse().map_err(|e| {
            ToolError::Configuration(format!("Invalid Postgres connection string: {e}"))
        })?;
        config.ssl_mode(tls.tokio_ssl_mode());
        Ok(Self { config, tls })
    }

    /// Salted SHA-256 over every connection parameter (password and TLS
    /// options included), so the pool map never stores a password as a key.
    /// The salt is random per process, so a leaked key cannot be brute-forced
    /// offline.  Fields come from explicit getters (not `Debug` output, which
    /// omits some of them); a new `Config` field must be added here.
    pub(crate) fn pool_key(&self) -> [u8; 32] {
        use tokio_postgres::config::Host;
        fn field(h: &mut Sha256, bytes: &[u8]) {
            h.update((bytes.len() as u64).to_be_bytes());
            h.update(bytes);
        }
        fn opt(h: &mut Sha256, v: Option<&[u8]>) {
            match v {
                Some(b) => {
                    h.update([1]);
                    field(h, b);
                }
                None => h.update([0]),
            }
        }
        fn dur(h: &mut Sha256, d: Option<std::time::Duration>) {
            opt(
                h,
                d.map(|d| d.as_nanos().to_be_bytes())
                    .as_ref()
                    .map(|b| &b[..]),
            );
        }
        let c = &self.config;
        let mut h = Sha256::new();
        h.update(b"noetl-tools/postgres-pool/v2");
        h.update(pool_key_salt());
        opt(&mut h, c.get_user().map(str::as_bytes));
        opt(&mut h, c.get_password());
        opt(&mut h, c.get_dbname().map(str::as_bytes));
        opt(&mut h, c.get_options().map(str::as_bytes));
        opt(&mut h, c.get_application_name().map(str::as_bytes));
        h.update((c.get_hosts().len() as u64).to_be_bytes());
        for host in c.get_hosts() {
            match host {
                Host::Tcp(name) => {
                    h.update([0]);
                    field(&mut h, name.as_bytes());
                }
                #[cfg(unix)]
                Host::Unix(path) => {
                    h.update([1]);
                    field(&mut h, path.as_os_str().as_encoded_bytes());
                }
            }
        }
        h.update((c.get_hostaddrs().len() as u64).to_be_bytes());
        for addr in c.get_hostaddrs() {
            field(&mut h, addr.to_string().as_bytes());
        }
        h.update((c.get_ports().len() as u64).to_be_bytes());
        for port in c.get_ports() {
            h.update(port.to_be_bytes());
        }
        dur(&mut h, c.get_connect_timeout().copied());
        dur(&mut h, c.get_tcp_user_timeout().copied());
        h.update([u8::from(c.get_keepalives())]);
        dur(&mut h, Some(c.get_keepalives_idle()));
        dur(&mut h, c.get_keepalives_interval());
        opt(
            &mut h,
            c.get_keepalives_retries()
                .map(u32::to_be_bytes)
                .as_ref()
                .map(|b| &b[..]),
        );
        // Small fieldless enums: their Debug names are stable identifiers.
        for e in [
            format!("{:?}", c.get_ssl_mode()),
            format!("{:?}", c.get_ssl_negotiation()),
            format!("{:?}", c.get_target_session_attrs()),
            format!("{:?}", c.get_channel_binding()),
            format!("{:?}", c.get_load_balance_hosts()),
        ] {
            field(&mut h, e.as_bytes());
        }
        let t = &self.tls;
        field(&mut h, t.mode.as_str().as_bytes());
        match &t.roots {
            RootSource::System => opt(&mut h, None),
            RootSource::File(path) => opt(&mut h, Some(path.as_bytes())),
        }
        match &t.client_cert {
            Some((cert, key)) => {
                h.update([1]);
                field(&mut h, cert.as_bytes());
                field(&mut h, key.as_bytes());
            }
            None => h.update([0]),
        }
        h.finalize().into()
    }

    /// Open one connection (no pool).
    pub(crate) async fn connect(
        &self,
    ) -> Result<
        (
            tokio_postgres::Client,
            impl std::future::Future<Output = Result<(), tokio_postgres::Error>> + Send + 'static,
        ),
        PgConnectError,
    > {
        let tls = self.tls.connector().map_err(PgConnectError::Config)?;
        self.config
            .connect(tls)
            .await
            .map_err(PgConnectError::Postgres)
    }
}

/// Failure to open a single connection.
#[derive(Debug)]
pub(crate) enum PgConnectError {
    /// Bad TLS configuration (unreadable root / client certificate file).
    Config(ToolError),
    /// The connection or handshake failed.
    Postgres(tokio_postgres::Error),
}

/// Accepts any server certificate (`prefer` / `require`): encryption without
/// authentication, as in libpq.  Handshake signatures are still checked.
#[derive(Debug)]
struct NoServerVerification(Arc<CryptoProvider>);

impl ServerCertVerifier for NoServerVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

/// `verify-ca`: the chain must lead to a trusted root; the hostname is not
/// checked.
#[derive(Debug)]
struct ChainOnlyVerifier {
    roots: Arc<RootCertStore>,
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for ChainOnlyVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let cert = ParsedCertificate::try_from(end_entity)?;
        verify_server_cert_signed_by_trust_anchor(
            &cert,
            &self.roots,
            intermediates,
            now,
            self.provider.signature_verification_algorithms.all,
        )?;
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opts(mode: Option<&str>, root: Option<&str>) -> PgTlsOptions {
        PgTlsOptions {
            sslmode: mode.map(str::to_string),
            sslrootcert: root.map(str::to_string),
            ..Default::default()
        }
    }

    #[test]
    fn sslmode_parsing() {
        for (s, m) in [
            ("disable", SslMode::Disable),
            ("allow", SslMode::Allow),
            ("prefer", SslMode::Prefer),
            ("require", SslMode::Require),
            ("verify-ca", SslMode::VerifyCa),
            ("Verify-Full", SslMode::VerifyFull),
        ] {
            assert_eq!(SslMode::parse(s).unwrap(), m);
        }
        let err = SslMode::parse("verify_full").unwrap_err().to_string();
        assert!(
            err.contains("verify_full") && err.contains("verify-full"),
            "{err}"
        );
    }

    #[test]
    fn default_is_plaintext_and_libpq_rules_apply() {
        let r = |m, root| ResolvedTls::resolve(&opts(m, root)).unwrap();
        let err = |o: &PgTlsOptions| ResolvedTls::resolve(o).unwrap_err().to_string();
        assert_eq!(r(None, None).mode, SslMode::Disable);
        assert_eq!(r(None, Some("system")).mode, SslMode::VerifyFull);
        assert_eq!(r(Some("allow"), None).mode, SslMode::Prefer);
        assert_eq!(r(Some("require"), None).mode, SslMode::Require);
        assert_eq!(r(Some("disable"), Some("/ca.pem")).mode, SslMode::Disable);
        // libpq: require + a root file = verify-ca.
        let t = r(Some("require"), Some("/ca.pem"));
        assert_eq!(t.mode, SslMode::VerifyCa);
        assert_eq!(t.roots, RootSource::File("/ca.pem".into()));
        let t = r(Some("verify-full"), Some("system"));
        assert_eq!((t.mode, t.roots), (SslMode::VerifyFull, RootSource::System));
        assert_eq!(r(Some("verify-full"), None).roots, RootSource::System);

        let half = PgTlsOptions {
            sslcert: Some("/c.pem".into()),
            sslmode: Some("require".into()),
            ..Default::default()
        };
        assert!(err(&half).contains("together"));
        assert!(ResolvedTls::resolve(&opts(Some("bogus"), None)).is_err());
    }

    #[test]
    fn empty_sslmode_is_rejected() {
        for raw in [Some(""), Some("  ")] {
            let e = ResolvedTls::resolve(&opts(raw, None))
                .unwrap_err()
                .to_string();
            assert!(e.contains("sslmode is empty"), "{e}");
        }
        for conn in ["postgresql://u@h/db?sslmode=", "host=h sslmode=''"] {
            let e = PgTarget::parse(conn).unwrap_err().to_string();
            assert!(e.contains("sslmode is empty"), "{conn}: {e}");
        }
        // An explicit override after the empty key still wins.
        let over = opts(Some("require"), None);
        let t = PgTarget::parse(&append_ssl_params("postgresql://u@h/db?sslmode=", &over).unwrap());
        assert_eq!(t.unwrap().tls.mode, SslMode::Require);
    }

    #[test]
    fn verify_ca_requires_a_root_file() {
        for root in [None, Some("system"), Some(" system ")] {
            let e = ResolvedTls::resolve(&opts(Some("verify-ca"), root))
                .unwrap_err()
                .to_string();
            assert!(
                e.contains("sslmode=verify-ca requires sslrootcert=<file>")
                    && e.contains("use verify-full with sslrootcert=system"),
                "{root:?}: {e}"
            );
        }
        let t = ResolvedTls::resolve(&opts(Some("verify-ca"), Some("/ca.pem"))).unwrap();
        assert_eq!(t.roots, RootSource::File("/ca.pem".into()));
    }

    #[test]
    fn system_roots_require_verify_full() {
        for mode in ["disable", "allow", "prefer", "require"] {
            let e = ResolvedTls::resolve(&opts(Some(mode), Some("system")))
                .unwrap_err()
                .to_string();
            assert!(
                e.contains("sslrootcert=system requires sslmode=verify-full"),
                "{mode}: {e}"
            );
        }
    }

    #[test]
    fn ssl_files_without_sslmode_are_rejected() {
        let files = [
            opts(None, Some("/ca.pem")),
            PgTlsOptions {
                sslcert: Some("/c.pem".into()),
                sslkey: Some("/c.key".into()),
                ..Default::default()
            },
            PgTlsOptions {
                sslkey: Some("/c.key".into()),
                ..Default::default()
            },
        ];
        for o in &files {
            let e = ResolvedTls::resolve(o).unwrap_err().to_string();
            assert!(e.contains("set sslmode"), "{o:?}: {e}");
        }
        let e = PgTarget::parse("postgresql://u@h/db?sslrootcert=/ca.pem")
            .unwrap_err()
            .to_string();
        assert!(e.contains("set sslmode"), "{e}");
        // `system` implies verify-full, so a client certificate may join it.
        let o = PgTlsOptions {
            sslrootcert: Some("system".into()),
            sslcert: Some("/c.pem".into()),
            sslkey: Some("/c.key".into()),
            ..Default::default()
        };
        assert_eq!(ResolvedTls::resolve(&o).unwrap().mode, SslMode::VerifyFull);
    }

    #[test]
    fn url_params_are_stripped() {
        let (s, o) = split_ssl_params(
            "postgresql://u:p%3Fw@h:5432/db?application_name=x&sslmode=verify-full&sslrootcert=%2Ftmp%2Fca.pem&connect_timeout=5",
        )
        .unwrap();
        assert_eq!(
            s,
            "postgresql://u:p%3Fw@h:5432/db?application_name=x&connect_timeout=5"
        );
        assert_eq!(o.sslmode.as_deref(), Some("verify-full"));
        assert_eq!(o.sslrootcert.as_deref(), Some("/tmp/ca.pem"));

        // Only TLS params: the `?` goes too.
        let (s, o) = split_ssl_params("postgres://u@h/db?sslmode=require").unwrap();
        assert_eq!(s, "postgres://u@h/db");
        assert_eq!(o.sslmode.as_deref(), Some("require"));

        // A raw `?` inside the credentials is not the query start.
        let (s, o) = split_ssl_params("postgresql://u:a?b@h/db?sslmode=disable").unwrap();
        assert_eq!(s, "postgresql://u:a?b@h/db");
        assert_eq!(o.sslmode.as_deref(), Some("disable"));
    }

    #[test]
    fn dsn_params_are_stripped() {
        let (s, o) = split_ssl_params(
            "host=h  user=u password='p w\\'x' sslmode = verify-ca sslrootcert='/a b/ca.pem' sslcert=/c sslkey=/k dbname=db",
        )
        .unwrap();
        assert_eq!(s, "host=h user=u password='p w\\'x' dbname=db");
        assert_eq!(o.sslmode.as_deref(), Some("verify-ca"));
        assert_eq!(o.sslrootcert.as_deref(), Some("/a b/ca.pem"));
        assert_eq!(o.sslcert.as_deref(), Some("/c"));
        assert_eq!(o.sslkey.as_deref(), Some("/k"));
        let cfg: tokio_postgres::Config = s.parse().unwrap();
        assert_eq!(cfg.get_password(), Some(&b"p w'x"[..]));
    }

    #[test]
    fn explicit_options_override_the_string() {
        let over = opts(Some("verify-full"), Some("/x/ca.pem"));
        for conn in [
            "postgresql://u@h/db?sslmode=disable",
            "postgresql://u@h/db",
            "host=h sslmode=disable",
        ] {
            let t = PgTarget::parse(&append_ssl_params(conn, &over).unwrap()).unwrap();
            assert_eq!(t.tls.mode, SslMode::VerifyFull, "{conn}");
            assert_eq!(t.tls.roots, RootSource::File("/x/ca.pem".into()));
            assert_eq!(
                t.config.get_ssl_mode(),
                tokio_postgres::config::SslMode::Require
            );
        }
        // Empty overrides leave the string alone.
        assert_eq!(
            append_ssl_params("host=h", &PgTlsOptions::default()).unwrap(),
            "host=h"
        );
    }

    #[test]
    fn target_sets_tokio_ssl_mode_and_rejects_bad_values() {
        use tokio_postgres::config::SslMode as T;
        let m = |c: &str| PgTarget::parse(c).unwrap().config.get_ssl_mode();
        assert_eq!(m("postgresql://u@h/db"), T::Disable);
        assert_eq!(m("postgresql://u@h/db?sslmode=prefer"), T::Prefer);
        assert_eq!(
            m("host=h sslmode=verify-ca sslrootcert=/ca.pem"),
            T::Require
        );
        let err = PgTarget::parse("postgresql://u:hunter2@h/db?sslmode=nope")
            .unwrap_err()
            .to_string();
        assert!(!err.contains("hunter2"), "{err}");
        let err = PgTarget::parse("postgresql://u:hunter2@h:notaport/db")
            .unwrap_err()
            .to_string();
        assert!(!err.contains("hunter2"), "{err}");
    }

    #[test]
    fn credentials_are_encoded() {
        let url = component_url("us@er", "p@ss/w:rd?#", "db.local", 5433, "my/db?");
        let cfg: tokio_postgres::Config = url.parse().unwrap();
        assert_eq!(cfg.get_user(), Some("us@er"));
        assert_eq!(cfg.get_password(), Some(&b"p@ss/w:rd?#"[..]));
        assert_eq!(cfg.get_dbname(), Some("my/db?"));
        assert_eq!(cfg.get_ports(), &[5433]);
        assert_eq!(
            cfg.get_hosts(),
            &[tokio_postgres::config::Host::Tcp("db.local".into())]
        );
        // TLS overrides then still parse.
        let t = PgTarget::parse(&append_ssl_params(&url, &opts(Some("require"), None)).unwrap())
            .unwrap();
        assert_eq!(t.config.get_password(), Some(&b"p@ss/w:rd?#"[..]));
        assert_eq!(t.tls.mode, SslMode::Require);
    }

    #[test]
    fn host_lists_keep_their_commas() {
        use tokio_postgres::config::Host;
        let url = component_url("u", "p@ss", "h1.local,h2.local", 5433, "db");
        assert_eq!(url, "postgresql://u:p%40ss@h1.local:5433,h2.local:5433/db");
        let cfg: tokio_postgres::Config = url.parse().unwrap();
        assert_eq!(
            cfg.get_hosts(),
            &[Host::Tcp("h1.local".into()), Host::Tcp("h2.local".into())]
        );
        assert_eq!(cfg.get_ports(), &[5433, 5433]);
        // Each host is still encoded on its own (an IPv6 literal's colons).
        let cfg: tokio_postgres::Config = component_url("u", "", "::1, h2", 5432, "db")
            .parse()
            .unwrap();
        assert_eq!(
            cfg.get_hosts(),
            &[Host::Tcp("::1".into()), Host::Tcp("h2".into())]
        );
        assert_eq!(cfg.get_ports(), &[5432, 5432]);
    }

    #[test]
    fn bracketed_ipv6_hosts_match_bare_ones() {
        use tokio_postgres::config::Host;
        let bare = component_url("u", "p", "::1, h2", 5432, "db");
        assert_eq!(component_url("u", "p", "[::1], h2", 5432, "db"), bare);
        let t = PgTarget::parse(&bare).unwrap();
        assert_eq!(
            t.config.get_hosts(),
            &[Host::Tcp("::1".into()), Host::Tcp("h2".into())]
        );
        assert_eq!(t.config.get_ports(), &[5432, 5432]);
        // Only one surrounding pair is stripped.
        assert_eq!(
            component_url("u", "", "[[::1]]", 5432, "db"),
            "postgresql://u@%5B%3A%3A1%5D:5432/db"
        );
    }

    #[test]
    fn trailing_backslash_cannot_swallow_appended_tls_params() {
        let req = opts(Some("require"), None);
        let e = append_ssl_params("host=h user=u password=abc\\", &req)
            .unwrap_err()
            .to_string();
        assert!(e.contains("ends with a backslash"), "{e}");
        assert!(!e.contains("abc"), "{e}");
        // An escaped (paired) backslash is fine and keeps the mode.
        let out = append_ssl_params("host=h password='abc\\\\'", &req).unwrap();
        let (_, o) = split_ssl_params(&out).unwrap();
        assert_eq!(o.sslmode.as_deref(), Some("require"));
        // Nothing to append: the string is left alone for tokio-postgres.
        assert!(append_ssl_params("host=h password=abc\\", &PgTlsOptions::default()).is_ok());
    }

    #[test]
    fn dangling_values_cannot_swallow_appended_tls_params() {
        let req = opts(Some("require"), None);
        for conn in [
            "host=h password=",
            "host=h application_name = ",
            "host=h dbname",
            "host=h password='abc",
        ] {
            let e = append_ssl_params(conn, &req).unwrap_err().to_string();
            assert!(
                e.contains("malformed key=value connection string"),
                "{conn}: {e}"
            );
            assert!(!e.contains("host=h") && !e.contains("abc"), "{e}");
        }
        // Well-formed inputs keep every appended value.
        let all = PgTlsOptions {
            sslmode: Some("verify-full".into()),
            sslrootcert: Some("/a b/ca'.pem".into()),
            sslcert: Some("/c\\d.pem".into()),
            sslkey: Some("/k&e=y#.pem".into()),
        };
        for conn in ["", "host=h password='x y'", "postgresql://u:p@h/db?x=1"] {
            let out = append_ssl_params(conn, &all).unwrap();
            assert_eq!(split_ssl_params(&out).unwrap().1, all, "{conn}");
        }
    }

    #[test]
    fn malformed_dsn_is_rejected_without_echoing_it() {
        for conn in [
            "host=h password=hunter2 dbname",
            "host=h password='hunter2",
            "host=h password=",
        ] {
            let e = split_ssl_params(conn).unwrap_err().to_string();
            assert!(e.contains("malformed key=value connection string"), "{e}");
            assert!(!e.contains("hunter2") && !e.contains("host=h"), "{e}");
            assert!(PgTarget::parse(conn).is_err());
        }
    }

    #[test]
    fn client_config_offers_postgresql_alpn() {
        for (mode, root) in [
            ("disable", None),
            ("prefer", None),
            ("require", None),
            ("verify-full", Some("system".to_string())),
            ("verify-ca", Some(fixture("ca.pem"))),
        ] {
            let config = ResolvedTls::resolve(&opts(Some(mode), root.as_deref()))
                .unwrap()
                .client_config()
                .unwrap();
            assert_eq!(
                config.alpn_protocols,
                vec![b"postgresql".to_vec()],
                "{mode}"
            );
        }
    }

    #[test]
    fn pool_key_separates_credentials_and_tls() {
        let k = |c: &str| PgTarget::parse(c).unwrap().pool_key();
        let base = k("postgresql://u:a@h/db");
        assert_eq!(base, k("postgresql://u:a@h/db"));
        assert_ne!(base, k("postgresql://u:b@h/db"));
        assert_ne!(base, k("postgresql://u@h/db"));
        assert_ne!(base, k("postgresql://v:a@h/db"));
        assert_ne!(base, k("postgresql://u:a@h/db?sslmode=require"));
        assert_ne!(
            k("postgresql://u:a@h/db?sslmode=verify-full&sslrootcert=/a.pem"),
            k("postgresql://u:a@h/db?sslmode=verify-full&sslrootcert=/b.pem")
        );
        // Fields `Config`'s Debug output leaves out still separate pools.
        let tls = k("postgresql://u:a@h/db?sslmode=require");
        assert_ne!(
            tls,
            k("postgresql://u:a@h/db?sslmode=require&sslnegotiation=direct")
        );
        assert_ne!(base, k("postgresql://u:a@h/db?connect_timeout=5"));
        assert_ne!(base, k("postgresql://u:a@h1,h/db"));
        // URL and DSN spellings of the same target share a pool.
        assert_eq!(base, k("host=h port=5432 user=u password=a dbname=db"));
        // The key is salted: not the plain digest of anything fixed.
        assert_ne!(pool_key_salt(), &[0u8; 32]);
    }

    fn fixture(name: &str) -> String {
        format!(
            "{}/tests/fixtures/pg-tls/{name}",
            env!("CARGO_MANIFEST_DIR")
        )
    }

    /// Run the verifier `mode` + `sslrootcert` select against the fixture
    /// server certificate (issued by `ca.pem` for `localhost` only).
    fn verify(mode: &str, root: Option<&str>, host: &str) -> Result<(), rustls::Error> {
        verify_cert("server.pem", mode, root, host)
    }

    fn verify_cert(
        server: &str,
        mode: &str,
        root: Option<&str>,
        host: &str,
    ) -> Result<(), rustls::Error> {
        let root = root.map(fixture);
        let tls = ResolvedTls::resolve(&opts(Some(mode), root.as_deref())).unwrap();
        let verifier = tls
            .server_verifier(Arc::new(rustls::crypto::ring::default_provider()))
            .unwrap();
        let cert = CertificateDer::from_pem_file(fixture(server)).unwrap();
        let name = ServerName::try_from(host.to_string()).unwrap();
        verifier
            .verify_server_cert(&cert, &[], &name, &[], UnixTime::now())
            .map(|_| ())
    }

    #[test]
    fn verify_full_checks_chain_and_hostname() {
        assert!(verify("verify-full", Some("ca.pem"), "localhost").is_ok());
        assert!(verify("verify-full", Some("ca.pem"), "127.0.0.1").is_err());
        assert!(verify("verify-full", Some("ca.pem"), "db.example.com").is_err());
        assert!(verify("verify-full", Some("other-ca.pem"), "localhost").is_err());
        // The public roots do not know the test CA.
        assert!(verify("verify-full", None, "localhost").is_err());
    }

    #[test]
    fn verify_full_matches_ip_sans() {
        // server-ip.pem: issued by ca.pem for IP:127.0.0.1 only.
        let v =
            |root: &str, host: &str| verify_cert("server-ip.pem", "verify-full", Some(root), host);
        assert!(v("ca.pem", "127.0.0.1").is_ok());
        assert!(v("ca.pem", "127.0.0.2").is_err());
        assert!(v("ca.pem", "localhost").is_err());
        assert!(v("other-ca.pem", "127.0.0.1").is_err());
    }

    #[test]
    fn verifying_modes_fail_on_a_missing_or_unusable_root_file() {
        for mode in ["verify-ca", "verify-full", "require"] {
            for (root, want) in [
                ("/nonexistent/ca.pem".to_string(), "Failed to read"),
                // A directory cannot be read as a file.
                (fixture(""), "Failed to read"),
                // Readable, but holds no certificate.
                (fixture("README.md"), "no usable certificate"),
            ] {
                let e = ResolvedTls::resolve(&opts(Some(mode), Some(&root)))
                    .unwrap()
                    .connector()
                    .err()
                    .unwrap()
                    .to_string();
                assert!(
                    e.contains("sslrootcert") && e.contains(want),
                    "{mode} {root}: {e}"
                );
            }
        }
    }

    #[test]
    fn verify_ca_checks_chain_only() {
        assert!(verify("verify-ca", Some("ca.pem"), "localhost").is_ok());
        assert!(verify("verify-ca", Some("ca.pem"), "127.0.0.1").is_ok());
        assert!(verify("verify-ca", Some("ca.pem"), "db.example.com").is_ok());
        assert!(verify("verify-ca", Some("other-ca.pem"), "localhost").is_err());
        // require + a root file is verify-ca (libpq).
        assert!(verify("require", Some("ca.pem"), "127.0.0.1").is_ok());
        assert!(verify("require", Some("other-ca.pem"), "localhost").is_err());
    }

    #[test]
    fn require_and_prefer_do_not_verify() {
        for mode in ["require", "prefer", "allow"] {
            assert!(verify(mode, None, "db.example.com").is_ok(), "{mode}");
        }
    }

    #[test]
    fn connector_builds_without_process_default_provider() {
        for mode in ["disable", "prefer", "require"] {
            ResolvedTls::resolve(&opts(Some(mode), None))
                .unwrap()
                .connector()
                .unwrap();
        }
        ResolvedTls::resolve(&opts(Some("verify-full"), Some("system")))
            .unwrap()
            .connector()
            .unwrap();
        let err = ResolvedTls::resolve(&opts(Some("verify-ca"), Some("/nonexistent/ca.pem")))
            .unwrap()
            .connector()
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("sslrootcert"), "{err}");
        ResolvedTls::resolve(&opts(Some("verify-ca"), Some(&fixture("ca.pem"))))
            .unwrap()
            .connector()
            .unwrap();
        let client = PgTlsOptions {
            sslmode: Some("require".into()),
            sslcert: Some("/nonexistent/client.pem".into()),
            sslkey: Some("/nonexistent/client.key".into()),
            ..Default::default()
        };
        let err = ResolvedTls::resolve(&client)
            .unwrap()
            .connector()
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("sslcert"), "{err}");
    }
}
