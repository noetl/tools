//! Inline payload encoding, file uploads and downloads.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use bytes::Bytes;
use futures::StreamExt;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::config::{ContentFormat, GetDest, PutSource};
use super::config_error;
use super::response::Call;
use crate::error::ToolError;

const TEXT: &str = "text/plain; charset=utf-8";
const JSON: &str = "application/json";
const BINARY: &str = "application/octet-stream";

/// Read size for uploads and hashing.
const CHUNK: usize = 256 * 1024;

/// Encode `content:` and give its default content type.
pub(super) fn encode(
    content: Value,
    format: ContentFormat,
) -> Result<(Vec<u8>, &'static str), ToolError> {
    match (format, content) {
        (ContentFormat::Json, value) => Ok((value.to_string().into_bytes(), JSON)),
        (_, Value::Null) => Err(config_error(
            "'content' is null; use content_format: json to write a JSON null",
        )),
        (ContentFormat::Auto | ContentFormat::Text, Value::String(s)) => Ok((s.into_bytes(), TEXT)),
        (ContentFormat::Auto, value) => Ok((value.to_string().into_bytes(), JSON)),
        (ContentFormat::Base64, Value::String(s)) => {
            let compact: String = s.chars().filter(|c| !c.is_ascii_whitespace()).collect();
            BASE64
                .decode(compact)
                .map(|bytes| (bytes, BINARY))
                .map_err(|_| config_error("'content' is not valid base64"))
        }
        (format, _) => Err(config_error(format!(
            "'content' must be a string for content_format: {}",
            format.as_str()
        ))),
    }
}

/// Default content type of an uploaded file, by extension.
pub(super) fn content_type_for(path: &Path) -> &'static str {
    let extension = path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    match extension.as_str() {
        "json" => JSON,
        "csv" => "text/csv",
        "txt" => TEXT,
        "html" => "text/html",
        "xml" => "application/xml",
        "parquet" => "application/vnd.apache.parquet",
        "gz" => "application/gzip",
        "zip" => "application/zip",
        "pdf" => "application/pdf",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        _ => BINARY,
    }
}

/// Turn downloaded bytes into `(content_format, content)`.  `encoded` says
/// the bytes are still content-encoded (gzip), so they are not the text.
pub(super) fn decode(
    bytes: Vec<u8>,
    format: ContentFormat,
    content_type: Option<&str>,
    encoded: bool,
) -> Result<(&'static str, Value), ToolError> {
    let base64 = |bytes: &[u8]| ("base64", Value::String(BASE64.encode(bytes)));
    let explicit = matches!(format, ContentFormat::Text | ContentFormat::Json);
    if encoded && explicit {
        return Err(config_error(format!(
            "the object is stored with a content encoding and cannot be returned as {}; use \
             content_format: base64 or 'file_path'",
            format.as_str()
        )));
    }
    match format {
        ContentFormat::Base64 => Ok(base64(&bytes)),
        ContentFormat::Auto if encoded => Ok(base64(&bytes)),
        ContentFormat::Auto => {
            if content_type.is_some_and(is_json_type) {
                if let Ok(value) = serde_json::from_slice(&bytes) {
                    return Ok(("json", value));
                }
            }
            Ok(match String::from_utf8(bytes) {
                Ok(text) => ("text", Value::String(text)),
                Err(e) => base64(e.as_bytes()),
            })
        }
        ContentFormat::Text => String::from_utf8(bytes)
            .map(|text| ("text", Value::String(text)))
            .map_err(|_| config_error("the object is not UTF-8 text; use content_format: base64")),
        ContentFormat::Json => serde_json::from_slice(&bytes)
            .map(|value| ("json", value))
            .map_err(|_| config_error("the object is not valid JSON; use content_format: auto")),
    }
}

fn is_json_type(content_type: &str) -> bool {
    let essence = content_type.split(';').next().unwrap_or_default().trim();
    essence.eq_ignore_ascii_case(JSON) || essence.to_ascii_lowercase().ends_with("+json")
}

/// A local file error by kind only: the OS text can quote the path.  Missing
/// files and permissions are configuration errors, since `Io` is retried.
pub(super) fn file_error(what: &str, e: &io::Error) -> ToolError {
    match e.kind() {
        io::ErrorKind::NotFound
        | io::ErrorKind::PermissionDenied
        | io::ErrorKind::NotADirectory
        | io::ErrorKind::IsADirectory => config_error(format!("{what}: {}", e.kind())),
        kind => ToolError::Io(format!("object_store {what}: {kind}")),
    }
}

/// Writing a download that has begun.  Whatever the kind, the destination was
/// usable a moment ago, so this is never a configuration error.
fn write_error(e: &io::Error) -> ToolError {
    ToolError::Io(format!(
        "object_store 'file_path' cannot be written: {}",
        e.kind()
    ))
}

/// A local failure while a request was being sent.
#[derive(Clone, Default)]
pub(super) struct UploadFailure {
    error: Arc<Mutex<Option<ToolError>>>,
    /// A file that is the whole request body and was empty when measured.
    empty: Option<Arc<tokio::sync::Mutex<tokio::fs::File>>>,
}

impl UploadFailure {
    pub(super) fn take(&self) -> Option<ToolError> {
        self.error.lock().unwrap_or_else(|e| e.into_inner()).take()
    }

    fn set(&self, error: ToolError) -> io::Error {
        *self.error.lock().unwrap_or_else(|e| e.into_inner()) = Some(error);
        io::Error::other("upload source failed")
    }

    /// Check an empty source once the connection is open, before anything is
    /// written to it.  With `Content-Length: 0` the request is complete after
    /// its headers and HTTP/1 never polls the body, so a check in the body
    /// would not run.
    pub(super) async fn check_before_sending(&self) -> io::Result<()> {
        match &self.empty {
            Some(file) => expect_end(&mut *file.lock().await)
                .await
                .map_err(|e| self.set(e)),
            None => Ok(()),
        }
    }
}

fn changed() -> ToolError {
    ToolError::ExecutionFailed(
        "object_store: the file at 'file_path' changed while it was uploaded; nothing was stored"
            .into(),
    )
}

/// Fail unless everything in `file` has been read.
async fn expect_end(file: &mut tokio::fs::File) -> Result<(), ToolError> {
    match file.read(&mut [0u8; 1]).await {
        Ok(0) => Ok(()),
        Ok(_) => Err(changed()),
        Err(e) => Err(file_error("'file_path' cannot be read", &e)),
    }
}

/// An upload payload of known length.
pub(super) enum Upload {
    Bytes(Bytes),
    File { file: tokio::fs::File, len: u64 },
}

impl Upload {
    /// Open the source.  Only regular files are accepted: a FIFO would block
    /// and has no length.
    pub(super) async fn open(source: PutSource) -> Result<Self, ToolError> {
        let path = match source {
            PutSource::Inline(bytes) => return Ok(Upload::Bytes(bytes)),
            PutSource::File(path) => path,
        };
        let what = "'file_path' cannot be read";
        let metadata = tokio::fs::metadata(&path)
            .await
            .map_err(|e| file_error(what, &e))?;
        if !metadata.is_file() {
            return Err(config_error("'file_path' is not a regular file"));
        }
        let file = tokio::fs::File::open(&path)
            .await
            .map_err(|e| file_error(what, &e))?;
        let len = file
            .metadata()
            .await
            .map_err(|e| file_error(what, &e))?
            .len();
        Ok(Upload::File { file, len })
    }

    pub(super) fn len(&self) -> u64 {
        match self {
            Upload::Bytes(bytes) => bytes.len() as u64,
            Upload::File { len, .. } => *len,
        }
    }

    /// Lower-case hex SHA-256; a file is read once and rewound.
    #[cfg(feature = "s3")]
    pub(super) async fn sha256(&mut self) -> Result<String, ToolError> {
        use sha2::{Digest, Sha256};
        use tokio::io::AsyncSeekExt;
        let file = match self {
            Upload::Bytes(bytes) => return Ok(crate::sigv4::sha256_hex(bytes)),
            Upload::File { file, .. } => file,
        };
        let failed = |e: io::Error| file_error("'file_path' cannot be read", &e);
        let mut hash = Sha256::new();
        let mut buf = vec![0u8; CHUNK];
        loop {
            let n = file.read(&mut buf).await.map_err(failed)?;
            if n == 0 {
                break;
            }
            hash.update(&buf[..n]);
        }
        file.rewind().await.map_err(failed)?;
        Ok(crate::sigv4::hex_lower(&hash.finalize()))
    }

    /// The request body: `before`, the payload, `after`.  The caller must
    /// send `Content-Length`, which keeps a streamed body un-chunked.
    pub(super) fn into_body(
        self,
        before: Vec<u8>,
        after: Vec<u8>,
        failure: &mut UploadFailure,
    ) -> reqwest::Body {
        match self {
            Upload::Bytes(bytes) if before.is_empty() && after.is_empty() => bytes.into(),
            Upload::Bytes(bytes) => [&before[..], &bytes[..], &after[..]].concat().into(),
            Upload::File { file, len: 0 } if before.is_empty() && after.is_empty() => {
                failure.empty = Some(Arc::new(tokio::sync::Mutex::new(file)));
                Bytes::new().into()
            }
            Upload::File { file, len } => {
                let edge = |part: Vec<u8>| {
                    futures::stream::iter(
                        (!part.is_empty()).then(|| Ok::<_, io::Error>(Bytes::from(part))),
                    )
                };
                let body = edge(before)
                    .chain(file_chunks(file, len, failure.clone()))
                    .chain(edge(after));
                reqwest::Body::wrap_stream(body)
            }
        }
    }
}

/// Exactly `len` bytes of `file`.  A file that shrank or grew since it was
/// measured fails before its last chunk, so the server sees a short body and
/// stores nothing.  An empty file gives one empty chunk after the same check,
/// which relies on something following it in the body.
fn file_chunks(
    file: tokio::fs::File,
    len: u64,
    failure: UploadFailure,
) -> impl futures::Stream<Item = io::Result<Bytes>> + Send + 'static {
    futures::stream::try_unfold(
        (file, len, failure, false),
        |(mut file, mut left, failure, done)| async move {
            if done {
                return Ok(None);
            }
            let mut buf = vec![0u8; CHUNK.min(usize::try_from(left).unwrap_or(CHUNK))];
            if left > 0 {
                let n = match file.read(&mut buf).await {
                    Ok(0) => return Err(failure.set(changed())),
                    Ok(n) => n,
                    Err(e) => {
                        return Err(failure.set(file_error("'file_path' cannot be read", &e)));
                    }
                };
                buf.truncate(n);
                left -= n as u64;
            }
            if left == 0 {
                expect_end(&mut file).await.map_err(|e| failure.set(e))?;
            }
            Ok(Some((Bytes::from(buf), (file, left, failure, left == 0))))
        },
    )
}

/// A downloaded body.
pub(super) enum Received {
    Inline(Vec<u8>),
    /// Complete, but not yet renamed over its destination.
    File {
        temp: tempfile::NamedTempFile,
        dest: PathBuf,
        size: u64,
    },
}

/// Refuse a destination that a rename could not replace.
pub(super) fn check_destination(dest: &GetDest) -> Result<(), ToolError> {
    match dest {
        GetDest::File(path) if path.is_dir() => Err(config_error("'file_path' is a directory")),
        GetDest::File(path) if path.file_name().is_none() => {
            Err(config_error("'file_path' does not name a file"))
        }
        _ => Ok(()),
    }
}

/// Read a successful download.  Files go to a temporary file beside the
/// destination; dropping it (error, timeout) removes it.
pub(super) async fn receive(
    call: &Call<'_>,
    mut resp: reqwest::Response,
    dest: &GetDest,
) -> Result<Received, ToolError> {
    let expected = super::response::content_length(resp.headers());
    let check_length = |size: u64| match expected {
        Some(expected) if expected != size => Err(ToolError::Http(
            call.message("failed: the response body does not have the announced length"),
        )),
        _ => Ok(()),
    };
    match dest {
        GetDest::Inline { max, .. } => {
            let too_large = || {
                config_error(format!(
                    "the object is larger than max_inline_bytes ({max}); use 'file_path'"
                ))
            };
            if expected.is_some_and(|n| n > *max) {
                return Err(too_large());
            }
            let mut out = Vec::new();
            while let Some(chunk) = resp.chunk().await.map_err(|e| call.read_error(e))? {
                if (out.len() + chunk.len()) as u64 > *max {
                    return Err(too_large());
                }
                out.extend_from_slice(&chunk);
            }
            check_length(out.len() as u64)?;
            Ok(Received::Inline(out))
        }
        GetDest::File(dest) => {
            // Nothing is written yet: an unusable destination is a
            // configuration error.
            let failed = |e: io::Error| file_error("'file_path' cannot be written", &e);
            let dir = match dest.parent() {
                Some(dir) if !dir.as_os_str().is_empty() => dir,
                _ => Path::new("."),
            };
            tokio::fs::create_dir_all(dir).await.map_err(failed)?;
            let temp = tempfile::NamedTempFile::new_in(dir).map_err(failed)?;
            let mut file = tokio::fs::File::from_std(temp.as_file().try_clone().map_err(failed)?);
            let size = write_body(call, resp, &mut file).await?;
            check_length(size)?;
            Ok(Received::File {
                temp,
                dest: dest.clone(),
                size,
            })
        }
    }
}

/// Write a response body to `file`; returns its size.
pub(super) async fn write_body(
    call: &Call<'_>,
    mut resp: reqwest::Response,
    file: &mut (impl AsyncWrite + Unpin),
) -> Result<u64, ToolError> {
    let mut size = 0u64;
    while let Some(chunk) = resp.chunk().await.map_err(|e| call.read_error(e))? {
        file.write_all(&chunk).await.map_err(|e| write_error(&e))?;
        size += chunk.len() as u64;
    }
    file.flush().await.map_err(|e| write_error(&e))?;
    Ok(size)
}

/// Atomically move a complete download over its destination.
pub(super) fn persist(temp: tempfile::NamedTempFile, dest: &Path) -> Result<(), ToolError> {
    temp.persist(dest)
        .map(drop)
        .map_err(|e| file_error("'file_path' cannot be replaced", &e.error))
}
