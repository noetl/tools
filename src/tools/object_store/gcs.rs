//! Google Cloud Storage backend: JSON API, single-request uploads.

use reqwest::header::{
    HeaderMap, HeaderValue, ACCEPT_ENCODING, AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE,
};
use reqwest::{Method, RequestBuilder, Response, Url};
use serde_json::{json, Map, Value};

use super::config::{GetDest, Page, PutSource, Request};
use super::payload::{Upload, UploadFailure};
use super::response::{
    header_text, normalize_time, real_encoding, strip_quotes, Call, Effect, Failure, ObjectInfo,
    Outcome,
};
use super::{config_error, payload};
use crate::error::ToolError;
use crate::http_endpoint::{canonical_query, percent_encode};
use crate::redact::Secret;

/// Largest JSON response accepted (a page of 1000 objects with metadata).
const MAX_JSON_BYTES: usize = 32 * 1024 * 1024;

pub(super) struct Gcs<'a> {
    pub call: &'a Call<'a>,
    pub token: Option<Secret>,
}

impl Gcs<'_> {
    pub(super) async fn run(&self, request: Request) -> Result<Outcome, ToolError> {
        match request {
            Request::BucketCreate {
                bucket,
                location,
                exist_ok,
            } => self.bucket_create(&bucket, location, exist_ok).await,
            Request::BucketList { page } => self.bucket_list(&page).await,
            Request::BucketDelete { bucket, missing_ok } => {
                self.delete(&bucket_path(&bucket), missing_ok, json!({}))
                    .await
            }
            Request::ObjectPut {
                bucket,
                key,
                source,
                content_type,
                metadata,
            } => {
                let metadata = json!(metadata);
                self.object_put(&bucket, &key, source, &content_type, metadata)
                    .await
            }
            Request::ObjectGet {
                bucket,
                key,
                dest,
                missing_ok,
                include_metadata,
            } => {
                let path = object_path(&bucket, &key);
                self.object_get(&path, dest, missing_ok, include_metadata)
                    .await
            }
            Request::ObjectList {
                bucket,
                delimiter,
                page,
            } => self.object_list(&bucket, delimiter, &page).await,
            Request::ObjectHead { bucket, key } => {
                self.object_head(&object_path(&bucket, &key)).await
            }
            Request::ObjectDelete {
                bucket,
                key,
                missing_ok,
            } => {
                self.delete(
                    &object_path(&bucket, &key),
                    missing_ok,
                    json!({"existed": true}),
                )
                .await
            }
        }
    }

    fn request(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, &str)],
    ) -> Result<RequestBuilder, ToolError> {
        let mut url = self.call.target.gcs_url(path)?;
        if !query.is_empty() {
            url.set_query(Some(&canonical_query(query)));
        }
        let headers = auth_headers(&url, self.token.as_ref())?;
        Ok(self.call.client.request(method, url).headers(headers))
    }

    async fn json(&self, resp: Response, effect: Effect) -> Result<Value, ToolError> {
        let body = self.call.body(resp, MAX_JSON_BYTES, effect).await?;
        serde_json::from_slice::<Value>(&body)
            .ok()
            .filter(Value::is_object)
            .ok_or_else(|| self.call.bad_response(effect))
    }

    fn project(&self) -> Result<&str, ToolError> {
        self.call.target.project.as_deref().ok_or_else(|| {
            config_error(
                "this GCS operation needs a project: set 'project' or GOOGLE_CLOUD_PROJECT",
            )
        })
    }

    async fn bucket_create(
        &self,
        bucket: &str,
        location: Option<String>,
        exist_ok: bool,
    ) -> Result<Outcome, ToolError> {
        let project = self.project()?;
        let mut body = json!({"name": bucket});
        if let Some(location) = location {
            body["location"] = json!(location);
        }
        let request = self
            .request(Method::POST, "/storage/v1/b", &[("project", project)])?
            .json(&body);
        let resp = self.call.send(request, Effect::Mutation, None).await?;
        let status = resp.status();
        if status.is_success() {
            let created = self.json(resp, Effect::Mutation).await?;
            return Ok(self
                .call
                .success(
                    status.as_u16(),
                    json!({"created": true, "location": text(&created, "location"),
                           "project": project}),
                )
                .into());
        }
        let failure = self.call.failure(resp).await;
        if failure.status == 409 && exist_ok {
            // Bucket names are global: only an accessible bucket counts.
            let request = self.request(Method::GET, &bucket_path(bucket), &[])?;
            let resp = self.call.send(request, Effect::Read, None).await?;
            if resp.status().is_success() {
                let existing = self.json(resp, Effect::Read).await?;
                return Ok(self
                    .call
                    .success(
                        failure.status,
                        json!({"created": false, "location": text(&existing, "location"),
                               "project": project}),
                    )
                    .into());
            }
        }
        self.call
            .report(failure, Effect::Mutation)
            .map(Outcome::from)
    }

    async fn bucket_list(&self, page: &Page) -> Result<Outcome, ToolError> {
        let project = self.project()?;
        let max = page.max_results.to_string();
        let mut query = page_query(page, &max);
        query.push(("project", project));
        let (status, body) = match self.list("/storage/v1/b", &query).await? {
            Ok(page) => page,
            Err(failure) => return self.call.report(failure, Effect::Read).map(Outcome::from),
        };
        let buckets: Vec<Value> = items(&body, "items")
            .map(|b| {
                json!({
                    "name": text(b, "name"),
                    "location": text(b, "location"),
                    "created_at": text(b, "timeCreated").and_then(normalize_time),
                })
            })
            .collect();
        let next = next_page(&body);
        Ok(self
            .call
            .success(
                status,
                json!({"count": buckets.len(), "buckets": buckets, "project": project,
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
        let mut query = page_query(page, &max);
        if let Some(delimiter) = &delimiter {
            query.push(("delimiter", delimiter));
        }
        let path = format!("{}/o", bucket_path(bucket));
        let (status, body) = match self.list(&path, &query).await? {
            Ok(page) => page,
            Err(failure) => return self.call.report(failure, Effect::Read).map(Outcome::from),
        };
        let objects: Vec<Value> = items(&body, "items")
            .map(|o| {
                json!({
                    "key": text(o, "name"),
                    "size": size(o),
                    "etag": text(o, "etag").map(strip_quotes),
                    "last_modified": text(o, "updated").and_then(normalize_time),
                    "content_type": text(o, "contentType"),
                })
            })
            .collect();
        let prefixes: Vec<&Value> = items(&body, "prefixes").collect();
        let next = next_page(&body);
        Ok(self
            .call
            .success(
                status,
                json!({"prefix": page.prefix, "delimiter": delimiter, "count": objects.len(),
                       "objects": objects, "prefixes": prefixes,
                       "truncated": next.is_some(), "next_page_token": next}),
            )
            .into())
    }

    async fn list(
        &self,
        path: &str,
        query: &[(&str, &str)],
    ) -> Result<Result<(u16, Value), Failure>, ToolError> {
        let request = self.request(Method::GET, path, query)?;
        let resp = self.call.send(request, Effect::Read, None).await?;
        let status = resp.status();
        if !status.is_success() {
            return Ok(Err(self.call.failure(resp).await));
        }
        Ok(Ok((status.as_u16(), self.json(resp, Effect::Read).await?)))
    }

    /// Delete a bucket or object.  Any 2xx is a success, whatever its body:
    /// emulators answer with `null` or nothing.
    async fn delete(
        &self,
        path: &str,
        missing_ok: bool,
        deleted: Value,
    ) -> Result<Outcome, ToolError> {
        let object = deleted.get("existed").is_some();
        let request = self.request(Method::DELETE, path, &[])?;
        let resp = self.call.send(request, Effect::Mutation, None).await?;
        let status = resp.status();
        let mut fields = deleted;
        if status.is_success() {
            fields["deleted"] = json!(true);
            return Ok(self.call.success(status.as_u16(), fields).into());
        }
        if status.as_u16() == 404 && missing_ok {
            fields["deleted"] = json!(false);
            if object {
                fields["existed"] = json!(false);
            }
            return Ok(self.call.success(404, fields).into());
        }
        let failure = self.call.failure(resp).await;
        self.call
            .report(failure, Effect::Mutation)
            .map(Outcome::from)
    }

    /// Upload as `multipart/related`: a JSON part with the object's metadata
    /// and the payload.  The payload part's `Content-Type` must equal the
    /// JSON `contentType`.
    async fn object_put(
        &self,
        bucket: &str,
        key: &str,
        source: PutSource,
        content_type: &str,
        metadata: Value,
    ) -> Result<Outcome, ToolError> {
        let file_path = match &source {
            PutSource::File(path) => Some(path.to_string_lossy().into_owned()),
            PutSource::Inline(_) => None,
        };
        let upload = Upload::open(source).await?;
        let size = upload.len();

        let mut resource = json!({"name": key, "contentType": content_type});
        if metadata.as_object().is_some_and(|m| !m.is_empty()) {
            resource["metadata"] = metadata;
        }
        let boundary = format!("noetl-{}", uuid::Uuid::new_v4().simple());
        let before = format!(
            "--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n\
             {resource}\r\n--{boundary}\r\nContent-Type: {content_type}\r\n\r\n"
        )
        .into_bytes();
        let after = format!("\r\n--{boundary}--\r\n").into_bytes();
        let length = before.len() as u64 + size + after.len() as u64;

        let path = format!("/upload{}/o", bucket_path(bucket));
        let mut failure = UploadFailure::default();
        let request = self
            .request(
                Method::POST,
                &path,
                &[("uploadType", "multipart"), ("name", key)],
            )?
            .header(
                CONTENT_TYPE,
                format!("multipart/related; boundary={boundary}"),
            )
            .header(CONTENT_LENGTH, length)
            .body(upload.into_body(before, after, &mut failure));
        let resp = self
            .call
            .send(request, Effect::Mutation, Some(&failure))
            .await?;
        let status = resp.status();
        if !status.is_success() {
            let failure = self.call.failure(resp).await;
            return self
                .call
                .report(failure, Effect::Mutation)
                .map(Outcome::from);
        }
        let stored = self.json(resp, Effect::Mutation).await?;
        Ok(self
            .call
            .success(
                status.as_u16(),
                json!({
                    "size": size,
                    "etag": text(&stored, "etag").map(strip_quotes),
                    "content_type": content_type,
                    "generation": generation(&stored),
                    "version_id": null,
                    "file_path": file_path,
                }),
            )
            .into())
    }

    async fn object_head(&self, path: &str) -> Result<Outcome, ToolError> {
        let request = self.request(Method::GET, path, &[])?;
        let resp = self.call.send(request, Effect::Read, None).await?;
        let status = resp.status().as_u16();
        if status == 404 {
            return Ok(self.call.missing_object().into());
        }
        if !resp.status().is_success() {
            let failure = self.call.failure(resp).await;
            return self.call.report(failure, Effect::Read).map(Outcome::from);
        }
        let object = self.json(resp, Effect::Read).await?;
        let mut fields = object_info(&object).into_fields();
        fields.insert("exists".into(), json!(true));
        fields.insert("size".into(), json!(size(&object)));
        Ok(self.call.success(status, Value::Object(fields)).into())
    }

    async fn object_get(
        &self,
        path: &str,
        dest: GetDest,
        missing_ok: bool,
        include_metadata: bool,
    ) -> Result<Outcome, ToolError> {
        payload::check_destination(&dest)?;
        // Custom metadata does not arrive with the download, so it is read
        // first, and the download is pinned to the same generation.
        let mut described = None;
        let mut pinned = None;
        if include_metadata {
            let request = self.request(Method::GET, path, &[])?;
            let resp = self.call.send(request, Effect::Read, None).await?;
            if !resp.status().is_success() {
                return self.not_downloaded(resp, missing_ok).await;
            }
            let info = object_info(&self.json(resp, Effect::Read).await?);
            if info.generation.is_none() {
                // Without it the bytes could belong to another generation
                // than the metadata.
                return Err(self.call.bad_response(Effect::Read));
            }
            pinned = info.generation.clone();
            described = Some(info);
        }

        // Asking for gzip makes GCS return a gzip object as it is stored.
        let mut resp = self.fetch(path, pinned.as_deref(), "gzip").await?;
        if resp.status().is_success() && compressed_in_transit(resp.headers()) {
            let generation = pinned.or_else(|| header_text(resp.headers(), "x-goog-generation"));
            drop(resp);
            resp = self.fetch(path, generation.as_deref(), "identity").await?;
        }
        if !resp.status().is_success() {
            return self.not_downloaded(resp, missing_ok).await;
        }
        let served = header_text(resp.headers(), "x-goog-generation");
        if let (Some(described), Some(served)) = (&described, &served) {
            if described.generation.as_ref() != Some(served) {
                return Err(self.call.bad_response(Effect::Read));
            }
        }

        let mut info = ObjectInfo::from_headers(resp.headers());
        info.generation = served;
        if let Some(described) = described {
            info.metadata = Some(described.metadata.unwrap_or_default());
            info.generation = info.generation.or(described.generation);
            info.etag = info.etag.or(described.etag);
            info.last_modified = info.last_modified.or(described.last_modified);
        }
        self.call.download(resp, &dest, info).await
    }

    async fn fetch(
        &self,
        path: &str,
        generation: Option<&str>,
        encoding: &'static str,
    ) -> Result<Response, ToolError> {
        let mut query = vec![("alt", "media")];
        if let Some(generation) = generation {
            query.push(("generation", generation));
        }
        let request = self
            .request(Method::GET, path, &query)?
            .header(ACCEPT_ENCODING, encoding);
        self.call.send(request, Effect::Read, None).await
    }

    async fn not_downloaded(&self, resp: Response, missing_ok: bool) -> Result<Outcome, ToolError> {
        if resp.status().as_u16() == 404 && missing_ok {
            return Ok(self.call.missing_object().into());
        }
        let failure = self.call.failure(resp).await;
        self.call.report(failure, Effect::Read).map(Outcome::from)
    }
}

/// The `Authorization` header.  Endpoint resolution already refuses
/// credentials over plaintext; this is the last check before they are sent.
fn auth_headers(url: &Url, token: Option<&Secret>) -> Result<HeaderMap, ToolError> {
    let mut headers = HeaderMap::new();
    if let Some(token) = token {
        let value = HeaderValue::from_str(&format!("Bearer {}", token.expose())).ok();
        let Some(mut value) = value.filter(|_| url.scheme() == "https") else {
            return Err(config_error(
                "the GCS token cannot be sent to this endpoint",
            ));
        };
        value.set_sensitive(true);
        headers.insert(AUTHORIZATION, value);
    }
    Ok(headers)
}

fn bucket_path(bucket: &str) -> String {
    format!("/storage/v1/b/{}", percent_encode(bucket, false))
}

fn object_path(bucket: &str, key: &str) -> String {
    format!("{}/o/{}", bucket_path(bucket), percent_encode(key, false))
}

fn page_query<'a>(page: &'a Page, max: &'a str) -> Vec<(&'a str, &'a str)> {
    let mut query = vec![("maxResults", max)];
    if let Some(prefix) = &page.prefix {
        query.push(("prefix", prefix));
    }
    if let Some(token) = &page.token {
        query.push(("pageToken", token));
    }
    query
}

/// A gzip response for an object that is not stored as gzip.
fn compressed_in_transit(headers: &HeaderMap) -> bool {
    let gzip = |name: &str| header_text(headers, name).map(|v| v.eq_ignore_ascii_case("gzip"));
    gzip("content-encoding") == Some(true) && gzip("x-goog-stored-content-encoding") == Some(false)
}

fn text<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key).and_then(Value::as_str)
}

/// Elements of an array field; emulators omit an empty one.
fn items<'a>(value: &'a Value, key: &str) -> impl Iterator<Item = &'a Value> {
    value
        .get(key)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
}

fn next_page(value: &Value) -> Option<&str> {
    text(value, "nextPageToken").filter(|t| !t.is_empty())
}

/// GCS sends sizes and generations as strings; some emulators as numbers.
fn size(value: &Value) -> Option<u64> {
    let size = value.get("size")?;
    size.as_u64().or_else(|| size.as_str()?.parse().ok())
}

/// A positive integer, kept as text: it exceeds JavaScript's safe-integer
/// range.  Anything else is no generation.
fn generation(value: &Value) -> Option<String> {
    let generation = match value.get("generation")? {
        Value::String(s) if s.bytes().all(|b| b.is_ascii_digit()) => s.parse().ok()?,
        Value::Number(n) => n.as_u64()?,
        _ => return None,
    };
    (generation > 0).then(|| generation.to_string())
}

fn object_info(object: &Value) -> ObjectInfo {
    let metadata = match object.get("metadata") {
        Some(Value::Object(map)) => map.clone(),
        _ => Map::new(),
    };
    ObjectInfo {
        etag: text(object, "etag").map(strip_quotes),
        content_type: text(object, "contentType").map(str::to_string),
        content_encoding: text(object, "contentEncoding")
            .map(str::to_string)
            .and_then(real_encoding),
        last_modified: text(object, "updated").and_then(normalize_time),
        metadata: Some(metadata),
        generation: generation(object),
        version_id: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bearer_is_sensitive_and_https_only() {
        let token = Secret::new("tenant_b");
        let https = Url::parse("https://storage.googleapis.com/x").unwrap();
        let headers = auth_headers(&https, Some(&token)).unwrap();
        assert_eq!(headers[AUTHORIZATION], "Bearer tenant_b");
        assert!(headers[AUTHORIZATION].is_sensitive());
        assert!(auth_headers(&https, None).unwrap().is_empty());
        let http = Url::parse("http://localhost:4443/x").unwrap();
        let e = auth_headers(&http, Some(&token)).unwrap_err().to_string();
        assert!(!e.contains("tenant_b"), "{e}");
    }
}
