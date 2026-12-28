//! S3 backend: REST API signed with SigV4, single-request uploads.

use reqwest::header::{HeaderMap, ACCEPT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE};
use reqwest::{Method, RequestBuilder, Response, Url};
use serde_json::{json, Map, Value};

use super::auth::Credentials;
use super::config::{GetDest, Page, PutSource, Request};
use super::endpoint::EndpointSource;
use super::payload::{Upload, UploadFailure};
use super::response::{
    content_length, header_text, normalize_time, strip_quotes, Call, Effect, Failure, ObjectInfo,
    Outcome, RawCode,
};
use super::xml::{self, Element};
use super::{config_error, payload};
use crate::error::ToolError;
use crate::http_endpoint::canonical_query;
use crate::sigv4::{self, EMPTY_SHA256};

/// Largest XML response accepted.
const MAX_XML_BYTES: usize = 16 * 1024 * 1024;
/// S3's limit for a single PUT.
const MAX_PUT_BYTES: u64 = 5 * 1024 * 1024 * 1024;
const META: &str = "x-amz-meta-";
/// MinIO puts the error code of a HEAD request here.
const MINIO_ERROR_CODE: &str = "x-minio-error-code";

pub(super) struct S3<'a> {
    pub call: &'a Call<'a>,
}

impl S3<'_> {
    pub(super) async fn run(&self, request: Request) -> Result<Outcome, ToolError> {
        match request {
            Request::BucketCreate {
                bucket,
                location,
                exist_ok,
            } => self.bucket_create(&bucket, location, exist_ok).await,
            Request::BucketList { page } => self.bucket_list(&page).await,
            Request::BucketDelete { bucket, missing_ok } => {
                self.bucket_delete(&bucket, missing_ok).await
            }
            Request::ObjectPut {
                bucket,
                key,
                source,
                content_type,
                metadata,
            } => {
                let metadata = metadata
                    .into_iter()
                    .map(|(name, value)| (format!("{META}{name}"), value))
                    .collect::<Vec<_>>();
                self.object_put(&bucket, &key, source, &content_type, &metadata)
                    .await
            }
            Request::ObjectGet {
                bucket,
                key,
                dest,
                missing_ok,
                // Metadata always arrives in headers.
                include_metadata: _,
            } => self.object_get(&bucket, &key, dest, missing_ok).await,
            Request::ObjectList {
                bucket,
                delimiter,
                page,
            } => self.object_list(&bucket, delimiter, &page).await,
            Request::ObjectHead { bucket, key } => self.object_head(&bucket, &key).await,
            Request::ObjectDelete { bucket, key, .. } => self.object_delete(&bucket, &key).await,
        }
    }

    /// Build a request, signed unless anonymous.  `amz` headers are signed
    /// and sent.
    fn request(
        &self,
        method: Method,
        mut url: Url,
        query: &[(&str, &str)],
        amz: &[(String, String)],
        payload_sha256: &str,
    ) -> Result<RequestBuilder, ToolError> {
        if !query.is_empty() {
            url.set_query(Some(&canonical_query(query)));
        }
        let target = self.call.target;
        let signature = match &target.credentials {
            Credentials::Static(keys) | Credentials::Env(keys) => sigv4::sign(
                &sigv4::SigningRequest {
                    method: method.as_str(),
                    url: &url,
                    headers: amz,
                    payload_sha256,
                },
                &sigv4::Credentials {
                    access_key_id: keys.access_key_id.expose(),
                    secret_access_key: keys.secret_access_key.expose(),
                    session_token: keys.session_token.as_ref().map(|t| t.expose()),
                },
                &target.region,
                chrono::Utc::now(),
            )?,
            _ => HeaderMap::new(),
        };
        let mut request = self
            .call
            .client
            .request(method, url)
            .headers(signature)
            .header(ACCEPT_ENCODING, "identity");
        for (name, value) in amz {
            request = request.header(name, value);
        }
        Ok(request)
    }

    /// Send a request without a payload.
    async fn simple(
        &self,
        method: Method,
        url: Url,
        query: &[(&str, &str)],
        effect: Effect,
    ) -> Result<Response, ToolError> {
        let request = self.request(method, url, query, &[], EMPTY_SHA256)?;
        self.call.send(request, effect, None).await
    }

    async fn report(&self, failure: Failure, effect: Effect) -> Result<Outcome, ToolError> {
        self.call.report(failure, effect).map(Outcome::from)
    }

    async fn bucket_create(
        &self,
        bucket: &str,
        location: Option<String>,
        exist_ok: bool,
    ) -> Result<Outcome, ToolError> {
        let target = self.call.target;
        // AWS refuses the constraint us-east-1.  Compatible servers differ in
        // what they accept, so it is only sent there when asked for.
        let constraint = location
            .or_else(|| (target.source == EndpointSource::Default).then(|| target.region.clone()))
            .filter(|l| l != "us-east-1");
        let body = constraint.as_ref().map_or_else(String::new, |location| {
            format!(
                "<CreateBucketConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
                 <LocationConstraint>{location}</LocationConstraint></CreateBucketConfiguration>"
            )
        });
        let url = target.s3_url(Some(bucket), None)?;
        let sha256 = sigv4::sha256_hex(body.as_bytes());
        let mut request = self
            .request(Method::PUT, url, &[], &[], &sha256)?
            .header(CONTENT_LENGTH, body.len());
        if !body.is_empty() {
            request = request.header(CONTENT_TYPE, "application/xml").body(body);
        }
        let resp = self.call.send(request, Effect::Mutation, None).await?;
        let status = resp.status();
        if status.is_success() {
            return Ok(self
                .call
                .success(
                    status.as_u16(),
                    json!({"created": true, "location": constraint}),
                )
                .into());
        }
        let failure = self.call.failure(resp).await;
        if exist_ok && failure.status == 409 && has_code(&failure, "BucketAlreadyOwnedByYou") {
            return Ok(self
                .call
                .success(
                    failure.status,
                    json!({"created": false, "location": constraint}),
                )
                .into());
        }
        self.report(failure, Effect::Mutation).await
    }

    async fn bucket_list(&self, page: &Page) -> Result<Outcome, ToolError> {
        let max = page.max_results.to_string();
        let mut query = vec![("max-buckets", max.as_str())];
        push_page(&mut query, page);
        let url = self.call.target.s3_url(None, None)?;
        let (status, root) = match self.list(url, &query, "ListAllMyBucketsResult").await? {
            Ok(page) => page,
            Err(failure) => return self.report(failure, Effect::Read).await,
        };
        // Servers may ignore `prefix`, so filter here too.
        let prefix = page.prefix.as_deref().unwrap_or_default();
        let buckets: Vec<Value> = root
            .children_named("Buckets")
            .flat_map(|b| b.children_named("Bucket"))
            .filter_map(|b| b.text_of("Name").map(|name| (name, b)))
            .filter(|(name, _)| name.starts_with(prefix))
            .map(|(name, b)| {
                json!({
                    "name": name,
                    "location": b.text_of("BucketRegion"),
                    "created_at": b.text_of("CreationDate").and_then(normalize_time),
                })
            })
            .collect();
        let next = root.text_of("ContinuationToken").filter(|t| !t.is_empty());
        Ok(self
            .call
            .success(
                status,
                json!({"count": buckets.len(), "buckets": buckets,
                       "truncated": next.is_some(), "next_page_token": next}),
            )
            .into())
    }

    async fn object_list(
        &self,
        bucket: &str,
        delimiter: Option<String>,
        page: &Page,
    ) -> Result<Outcome, ToolError> {
        let max = page.max_results.to_string();
        let mut query = vec![
            ("list-type", "2"),
            ("encoding-type", "url"),
            ("max-keys", max.as_str()),
        ];
        push_page(&mut query, page);
        if let Some(delimiter) = &delimiter {
            query.push(("delimiter", delimiter));
        }
        let url = self.call.target.s3_url(Some(bucket), None)?;
        let (status, root) = match self.list(url, &query, "ListBucketResult").await? {
            Ok(page) => page,
            Err(failure) => return self.report(failure, Effect::Read).await,
        };
        let unusable = || self.call.bad_response(Effect::Read);
        let encoded = root
            .text_of("EncodingType")
            .is_some_and(|t| t.trim().eq_ignore_ascii_case("url"));
        let objects = root
            .children_named("Contents")
            .map(|o| {
                let key = o.text_of("Key").and_then(|k| decode_key(k, encoded))?;
                Some(json!({
                    "key": key,
                    "size": o.text_of("Size").and_then(|s| s.trim().parse::<u64>().ok()),
                    "etag": o.text_of("ETag").map(strip_quotes),
                    "last_modified": o.text_of("LastModified").and_then(normalize_time),
                    "content_type": null,
                }))
            })
            .collect::<Option<Vec<Value>>>()
            .ok_or_else(unusable)?;
        let prefixes = root
            .children_named("CommonPrefixes")
            .flat_map(|p| p.children_named("Prefix"))
            .map(|p| decode_key(&p.text, encoded))
            .collect::<Option<Vec<String>>>()
            .ok_or_else(unusable)?;
        let truncated = root
            .text_of("IsTruncated")
            .is_some_and(|t| t.trim() == "true");
        // The token is opaque: it is never decoded.
        let next = root
            .text_of("NextContinuationToken")
            .filter(|t| truncated && !t.is_empty());
        if truncated && next.is_none() {
            // Without a token the caller would silently stop early.
            return Err(unusable());
        }
        Ok(self
            .call
            .success(
                status,
                json!({"prefix": page.prefix, "delimiter": delimiter, "count": objects.len(),
                       "objects": objects, "prefixes": prefixes,
                       "truncated": truncated, "next_page_token": next}),
            )
            .into())
    }

    /// GET an XML document whose root is `root_name`; any other document is
    /// unusable.  S3 can also answer 200 with an `<Error>` root.
    async fn list(
        &self,
        url: Url,
        query: &[(&str, &str)],
        root_name: &str,
    ) -> Result<Result<(u16, Element), Failure>, ToolError> {
        let resp = self.simple(Method::GET, url, query, Effect::Read).await?;
        let status = resp.status();
        if !status.is_success() {
            return Ok(Err(self.call.failure(resp).await));
        }
        let body = self.call.body(resp, MAX_XML_BYTES, Effect::Read).await?;
        let root = xml::parse(&body).ok_or_else(|| self.call.bad_response(Effect::Read))?;
        if root.name == "Error" {
            return Ok(Err(Failure {
                status: status.as_u16(),
                code: root.text_of("Code").map(|c| RawCode::new(c.trim())),
                hint: None,
            }));
        }
        if root.name != root_name {
            return Err(self.call.bad_response(Effect::Read));
        }
        Ok(Ok((status.as_u16(), root)))
    }

    async fn bucket_delete(&self, bucket: &str, missing_ok: bool) -> Result<Outcome, ToolError> {
        let url = self.call.target.s3_url(Some(bucket), None)?;
        let resp = self
            .simple(Method::DELETE, url, &[], Effect::Mutation)
            .await?;
        let status = resp.status();
        if status.is_success() {
            return Ok(self
                .call
                .success(status.as_u16(), json!({"deleted": true}))
                .into());
        }
        let failure = self.call.failure(resp).await;
        if missing_ok && is_missing(&failure, "NoSuchBucket") {
            return Ok(self.call.success(404, json!({"deleted": false})).into());
        }
        self.report(failure, Effect::Mutation).await
    }

    async fn object_put(
        &self,
        bucket: &str,
        key: &str,
        source: PutSource,
        content_type: &str,
        metadata: &[(String, String)],
    ) -> Result<Outcome, ToolError> {
        let file_path = match &source {
            PutSource::File(path) => Some(path.to_string_lossy().into_owned()),
            PutSource::Inline(_) => None,
        };
        let mut upload = Upload::open(source).await?;
        let size = upload.len();
        if size > MAX_PUT_BYTES {
            return Err(config_error(
                "the file is larger than 5 GiB, the S3 limit for a single upload; multipart \
                 uploads are not supported",
            ));
        }
        let sha256 = upload.sha256().await?;
        let url = self.call.target.s3_url(Some(bucket), Some(key))?;
        let mut failure = UploadFailure::default();
        let request = self
            .request(Method::PUT, url, &[], metadata, &sha256)?
            .header(CONTENT_TYPE, content_type)
            .header(CONTENT_LENGTH, size)
            .body(upload.into_body(Vec::new(), Vec::new(), &mut failure));
        let resp = self
            .call
            .send(request, Effect::Mutation, Some(&failure))
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let failure = self.call.failure(resp).await;
            return self.report(failure, Effect::Mutation).await;
        }
        Ok(self
            .call
            .success(
                status.as_u16(),
                json!({
                    "size": size,
                    "etag": header_text(resp.headers(), "etag").map(|e| strip_quotes(&e)),
                    "content_type": content_type,
                    "generation": null,
                    "version_id": header_text(resp.headers(), "x-amz-version-id"),
                    "file_path": file_path,
                }),
            )
            .into())
    }

    async fn object_get(
        &self,
        bucket: &str,
        key: &str,
        dest: GetDest,
        missing_ok: bool,
    ) -> Result<Outcome, ToolError> {
        payload::check_destination(&dest)?;
        let url = self.call.target.s3_url(Some(bucket), Some(key))?;
        let resp = self.simple(Method::GET, url, &[], Effect::Read).await?;
        if resp.status().is_success() {
            let info = object_info(resp.headers());
            return self.call.download(resp, &dest, info).await;
        }
        let failure = self.call.failure(resp).await;
        if missing_ok && is_missing(&failure, "NoSuchKey") {
            return Ok(self.call.missing_object().into());
        }
        self.report(failure, Effect::Read).await
    }

    async fn object_head(&self, bucket: &str, key: &str) -> Result<Outcome, ToolError> {
        let url = self.call.target.s3_url(Some(bucket), Some(key))?;
        let resp = self.simple(Method::HEAD, url, &[], Effect::Read).await?;
        let status = resp.status().as_u16();
        if status == 404 && is_missing_key_head(resp.headers()) {
            return Ok(self.call.missing_object().into());
        }
        if !resp.status().is_success() {
            let code = header_text(resp.headers(), MINIO_ERROR_CODE).map(RawCode::new);
            let mut failure = self.call.failure(resp).await;
            failure.code = failure.code.or(code);
            return self.report(failure, Effect::Read).await;
        }
        let mut fields = object_info(resp.headers()).into_fields();
        fields.insert("exists".into(), json!(true));
        fields.insert("size".into(), json!(content_length(resp.headers())));
        Ok(self.call.success(status, Value::Object(fields)).into())
    }

    async fn object_delete(&self, bucket: &str, key: &str) -> Result<Outcome, ToolError> {
        let url = self.call.target.s3_url(Some(bucket), Some(key))?;
        let resp = self
            .simple(Method::DELETE, url, &[], Effect::Mutation)
            .await?;
        let status = resp.status();
        if status.is_success() {
            // S3 answers 204 for an absent key too.
            return Ok(self
                .call
                .success(status.as_u16(), json!({"deleted": true, "existed": null}))
                .into());
        }
        let failure = self.call.failure(resp).await;
        // Some compatible servers report an absent key.
        if is_missing(&failure, "NoSuchKey") {
            return Ok(self
                .call
                .success(404, json!({"deleted": false, "existed": false}))
                .into());
        }
        self.report(failure, Effect::Mutation).await
    }
}

/// A 404 that says exactly what is missing.  Without that code it may come
/// from a gateway, or mean that the bucket is missing.
fn is_missing(failure: &Failure, code: &str) -> bool {
    failure.status == 404 && has_code(failure, code)
}

fn has_code(failure: &Failure, code: &str) -> bool {
    failure.code.as_ref().is_some_and(|c| c.is(code))
}

/// Whether a 404 to HEAD can be S3 saying that the key is missing.
///
/// A HEAD response has no body, so there is no `<Code>`.  AWS documents only a
/// generic 404, and RustFS sends the same headers for a missing key and a
/// missing bucket; MinIO names the reason in a header.  So: a reason, when
/// there is one, must be `NoSuchKey`, and the response must not announce a
/// body that is not XML, as a web server's or gateway's error page does.
fn is_missing_key_head(headers: &HeaderMap) -> bool {
    if let Some(code) = headers.get(MINIO_ERROR_CODE) {
        return code == "NoSuchKey";
    }
    let Some(content_type) = headers.get(CONTENT_TYPE) else {
        return !matches!(content_length(headers), Some(1..));
    };
    let content_type = String::from_utf8_lossy(content_type.as_bytes()).to_ascii_lowercase();
    let essence = content_type.split(';').next().unwrap_or_default().trim();
    matches!(essence, "application/xml" | "text/xml") || content_length(headers) == Some(0)
}

fn push_page<'a>(query: &mut Vec<(&'a str, &'a str)>, page: &'a Page) {
    if let Some(prefix) = &page.prefix {
        query.push(("prefix", prefix));
    }
    if let Some(token) = &page.token {
        query.push(("continuation-token", token));
    }
}

/// Decode a listed key.  Only a response that declares
/// `<EncodingType>url</EncodingType>` is decoded, and that encoding is
/// form-style: a space is `+` and a plus is `%2B`.
fn decode_key(key: &str, encoded: bool) -> Option<String> {
    if !encoded {
        return Some(key.to_string());
    }
    let spaced = key.replace('+', " ");
    percent_encoding::percent_decode_str(&spaced)
        .decode_utf8()
        .ok()
        .map(|key| key.into_owned())
}

fn object_info(headers: &HeaderMap) -> ObjectInfo {
    let metadata: Map<String, Value> = headers
        .iter()
        .filter_map(|(name, value)| {
            let name = name.as_str().strip_prefix(META)?;
            Some((
                name.to_string(),
                json!(String::from_utf8_lossy(value.as_bytes())),
            ))
        })
        .collect();
    ObjectInfo {
        metadata: Some(metadata),
        version_id: header_text(headers, "x-amz-version-id"),
        ..ObjectInfo::from_headers(headers)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listed_keys_decode_form_style_only_when_declared() {
        for (wire, want) in [
            ("a+b", "a b"),
            ("a%2Bb", "a+b"),
            ("a%252Bb", "a%2Bb"),
            ("a%2520b", "a%20b"),
            ("a%2F%2Fb%2F", "a//b/"),
            ("%C3%A9", "é"),
        ] {
            assert_eq!(decode_key(wire, true).as_deref(), Some(want));
            assert_eq!(decode_key(wire, false).as_deref(), Some(wire));
        }
        assert_eq!(decode_key("%FF", true), None);
    }
}
