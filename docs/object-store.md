# `kind: object_store`

Buckets and objects on Google Cloud Storage and on S3-compatible stores (AWS
S3, MinIO, RustFS, ...).  One kind, an explicit `provider`, eight operations.
Implementation: `src/tools/object_store/`.

It is not related to the NATS object-store operations of `kind: nats`, nor to
the Rust crate named `object_store`.

```yaml
- name: save_report
  tool:
    kind: object_store
    provider: gcs                 # gcs | s3; never guessed
    operation: object_put
    bucket: my-reports
    key: "daily/{{ workload.day }}.json"
    content: "{{ build_report }}"
    auth: my_gcp_credential       # omit to use ambient credentials
```

The Cargo features `gcs` and `s3` select the providers.  Using one that was
not compiled in is a configuration error that names the missing feature.

## Operations and fields

There are no aliases for operation or field names, and an unknown field is an
error.

| `operation` | Required | Optional |
|---|---|---|
| `bucket_create` | `bucket` | `project` (gcs), `location`, `exist_ok` (false) |
| `bucket_list` | | `project` (gcs), `prefix`, `max_results`, `page_token` |
| `bucket_delete` | `bucket` | `missing_ok` (false) |
| `object_put` | `bucket`, `key`, one of `content` / `file_path` | `content_format`, `content_type`, `metadata`, `max_inline_bytes` |
| `object_get` | `bucket`, `key` | `file_path`, `content_format`, `max_inline_bytes`, `include_metadata` (false), `missing_ok` (false) |
| `object_list` | `bucket` | `prefix`, `delimiter`, `max_results`, `page_token` |
| `object_head` | `bucket`, `key` | |
| `object_delete` | `bucket`, `key` | `missing_ok` (true; `false` is gcs only) |

Every operation also takes `provider`, `endpoint`, `auth`, `anonymous`,
`timeout_seconds` (1 to 86400, default 300; the step's `timeout` means the
same), and for s3 `region` and `addressing` (`auto`, `path`, `virtual`).

A field that the chosen operation or provider cannot use is an error, unless
it is blank.

* **Templates** are rendered exactly once, by the tool.  Text stays text:
  `"007"` and a string that looks like JSON are not converted.  A value that
  is only one expression, such as `"{{ step.rows }}"`, keeps its type.
* **Keys** are at most 1024 bytes and may contain anything except CR, LF, NUL
  and the path segments `.` and `..`.
* **`metadata`** names are lower-cased and use `[a-z0-9_-]`; values are
  printable ASCII without leading, trailing or repeated spaces.

## Payloads

`content` is sent as follows:

| `content_format` | Accepts | Default `content_type` |
|---|---|---|
| `auto` (default) | text as is; anything else as JSON | `text/plain; charset=utf-8` or `application/json` |
| `text` | text | `text/plain; charset=utf-8` |
| `json` | any value, JSON-encoded (text gets quotes) | `application/json` |
| `base64` | base64 text, decoded before sending | `application/octet-stream` |

An inline `object_get` returns `content` and says in `content_format` what it
is.  `auto` gives parsed JSON for a JSON content type, otherwise text, and
base64 for anything that is not UTF-8.  Inline payloads are limited by
`max_inline_bytes` (default 10 MiB, at most 100 MiB).

`file_path` streams instead, and suits large or binary objects:

* **Upload** reads one regular file, which may be empty.  If its size changes
  during the upload, the step fails and nothing is stored.
* **Download** writes a temporary file beside the destination and renames it
  when complete, creating parent directories.  A failed download leaves an
  existing file untouched.  On Unix the new file has mode 0600.

Objects stored with `Content-Encoding: gzip` are returned as stored:
`content_encoding` is `gzip` and inline content is base64.

## Authentication

| `auth` | Meaning |
|---|---|
| `my_alias` or `{credential: my_alias}` | A credential the runner resolved |
| a mapping (below) | Literal values, never looked up as aliases |
| `{mode: none}`, or `anonymous: true` | Unauthenticated |
| absent | Ambient credentials (below) |

| `mode` | Provider | Fields |
|---|---|---|
| `bearer` | gcs | `token` (or `access_token`) |
| `service_account` | gcs | `service_account_json` or `service_account_file` |
| `gcp_adc` | gcs | Application Default Credentials |
| `static` | s3 | `access_key_id`, `secret_access_key`, optional `session_token` (each also with an `aws_` prefix) |
| `env` | s3 | `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` |

`mode` may be omitted when the fields make it clear.  The mapping can also
carry `endpoint`, `region` and `project`.

```yaml
auth:
  access_key_id: "{{ keychain.minio.access_key_id }}"
  secret_access_key: "{{ keychain.minio.secret_access_key }}"
```

* A bare string is always an alias.  To pass a token, use `auth: {token: ...}`.
* A **blank** `auth` is an error, so an undefined template never falls back to
  the worker's own identity.
* **Ambient** means ADC for gcs (only sent to `*.googleapis.com`) and the
  `AWS_*` key variables for s3.  AWS profiles, SSO, web identity and instance
  or task roles are not supported.
* A service-account key's `token_uri` must be a Google host.

## Endpoints

The first one that is set wins; `endpoint_source` in the result says which.

| gcs | s3 |
|---|---|
| `endpoint` | `endpoint` |
| `STORAGE_EMULATOR_HOST` | `endpoint` in `auth` |
| `endpoint` in `auth` | `AWS_ENDPOINT_URL_S3`, then `AWS_ENDPOINT_URL` |
| `https://storage.googleapis.com` | `https://s3.<region>.amazonaws.com` |

For gcs:

* With `STORAGE_EMULATOR_HOST`, requests are always anonymous.  `auth` is
  checked for its shape but not resolved.
* An explicit `http://` endpoint is anonymous when there is no `auth`.  With
  credentials it is an error: a token is never sent over plaintext.
* A custom `https://` endpoint needs explicit `auth`.
* The endpoint is the server root, without `/storage/v1`.

For s3, `http://` is allowed with credentials, because MinIO is commonly run
that way and the secret key itself is never sent.  A session token is sent as
a header, so prefer `https://` when using one.  The region is `region`, then
`region` in `auth`, `AWS_REGION`, `AWS_DEFAULT_REGION`, `us-east-1`.

Redirects are not followed.  The standard proxy variables apply, so a local
emulator behind `HTTP_PROXY` needs `NO_PROXY=127.0.0.1,localhost`.

### Local emulators

```sh
docker run -p 4443:4443 fsouza/fake-gcs-server -scheme http
export STORAGE_EMULATOR_HOST=127.0.0.1:4443

docker run -p 9000:9000 cgr.dev/chainguard/minio server /data
# endpoint: http://127.0.0.1:9000, auth: the MinIO access key and secret
```

`fake-gcs-server` defaults to HTTPS with its own certificate, hence
`-scheme http`.

## Results

Every result has `provider`, `operation`, `status_code`, `auth_mode` and
`endpoint_source`, plus `bucket`, `key` and `uri` where they apply.

| Operation | Further fields |
|---|---|
| `bucket_create` | `created`, `location`, `project` (gcs) |
| `bucket_list` | `buckets` (`name`, `location`, `created_at`), `count`, `truncated`, `next_page_token` |
| `bucket_delete` | `deleted` |
| `object_put` | `size`, `etag`, `content_type`, `generation` (gcs), `version_id` (s3), `file_path` |
| `object_get` | `exists`, `size`, `etag`, `content_type`, `content_encoding`, `last_modified`, `metadata`, `generation`, `version_id`, then `content` and `content_format`, or `file_path` |
| `object_head` | as `object_get`, without the payload |
| `object_list` | `objects` (`key`, `size`, `etag`, `last_modified`, `content_type`), `prefixes`, `prefix`, `delimiter`, `count`, `truncated`, `next_page_token` |
| `object_delete` | `deleted`, `existed` (null when the provider does not say, as on S3) |

* A listing is **one page** of at most `max_results` (1 to 1000, default
  1000).  Pass `next_page_token` back as `page_token` for the next.
* `object_get` fills `metadata` only with `include_metadata: true`.  On gcs
  that costs one more request.
* `object_get` with `include_metadata: true` on gcs reads the metadata first
  and then exactly that generation.  Metadata without a usable `generation` is
  an error, and the content is not requested.
* `missing_ok` on s3 needs the server to say what is missing: a 404 whose error
  document has the code `NoSuchKey` (`object_get`) or `NoSuchBucket`
  (`bucket_delete`).  Any other 404 (another code, or an empty, malformed, cut
  short or more than 64 KiB long body) is an error.  On gcs every 404 counts,
  because GCS does not clearly tell a missing object from a missing bucket.
* `object_head` on a missing object succeeds with `exists: false`.  On s3 the
  answer to a HEAD request has no body and so no error code, and this rule
  applies to a 404:
  1. With an `x-minio-error-code` header (MinIO), only `NoSuchKey` means that
     the object is missing; anything else, such as `NoSuchBucket`, is an error.
  2. Otherwise a response that announces a body other than XML, such as the
     HTML page of a gateway, is an error.
  3. Otherwise the object is reported as missing.  AWS documents only a generic
     404 and RustFS sends the same headers in both cases, so there a missing
     *bucket* also gives `exists: false`.  Use `object_list` to tell them apart.
* `exist_ok` accepts only a bucket the caller already has access to.

## Failures and retries

An HTTP failure is an error result with `status_code` and
`error: {code, category}`.  Server messages are not copied, because S3 error
bodies can repeat signed headers.

| Situation | Outcome |
|---|---|
| Wrong config, unreadable local file, payload over the limit | configuration error; not retried |
| Connection could not be opened, or the time ran out before it was (DNS, TCP, proxy, TLS) | retryable, also for a create, put or delete |
| Read lost its connection, or writing a download that has begun failed (disk full, permission withdrawn) | retryable |
| Read got 5xx, or anything got 3xx or 4xx | error result; retried if the status is in `retry_on_status` (default 429, 502, 503, 504) |
| Create, put or delete with a lost response, 408, 5xx or a timeout once connected | **ambiguous; never retried automatically** |

Each create, put or delete opens a connection of its own.  That is how the tool
knows whether the request can have been sent, at the price of one connection
setup per change; reads share pooled connections.

In the last case the change may have happened.  Check with `object_head` or
`bucket_list` before repeating it.

## Limits

* Single HTTP request; no S3 multipart upload and no GCS resumable upload.  S3
  accepts at most 5 GiB this way.  (On GCS that request uses the
  `multipart/related` content type to carry the metadata and the content.)
* No presigned URLs, copy, versioning, ACL or lifecycle operations.
* **Real GCS and AWS S3 are not claimed as supported for production yet.**
  That needs recorded runs against the real services, approved by the owner.
  Until then two details rest on documentation and emulators: how S3 lists a
  space with `encoding-type=url` (MinIO sends `+`, RustFS `%20`; both are
  decoded), and the `x-goog-*` headers GCS sends with downloads.

## Conformance runs

`cargo test` uses mock servers inside the test process.  An opt-in suite,
`tests/object_store_conformance.rs`, runs all eight operations, keys such as
`a b` and `a+b`, and (gcs) generation and gzip headers against a real emulator.
It accepts only loopback endpoints, ignores proxy variables, follows no
redirect, and removes what it creates.  Run it on a
development machine, not in CI.

The images it was last run with, on 2026-12-27; all four passed:

| Server | Image |
|---|---|
| fake-gcs-server 1.56.1 | `docker.io/fsouza/fake-gcs-server@sha256:797ce226d62f947c009dc40246b30cfb456b8473d8241407f9d6f2c04e4d69ef` |
| storage-testbench v0.67.0 | `gcr.io/cloud-devrel-public-resources/storage-testbench@sha256:06729d407e8bba055798707dccfffd1f792ea818937954c56a776811116ede5c` |
| MinIO RELEASE.2026-12-21T00-09-29Z | `cgr.dev/chainguard/minio@sha256:a983f12acfd924339915814eac52147034055aaf58d3f1374f1f51dd4a1bc8e9` |
| RustFS 1.1.0 | `docker.io/rustfs/rustfs@sha256:2b7ab5b97481d4670de29826b09999ec809ad94e1825cec39642023477742620` |

Start one GCS and one S3 server (`podman` works the same way):

```sh
# GCS: one of
docker run --rm -d -p 127.0.0.1:4443:4443 IMAGE -scheme http -public-host 127.0.0.1:4443   # fake-gcs-server
docker run --rm -d -p 127.0.0.1:4443:9000 --platform linux/amd64 IMAGE                     # storage-testbench

# S3: one of
docker run --rm -d -p 127.0.0.1:9000:9000 -e MINIO_ROOT_USER=conformance \
  -e MINIO_ROOT_PASSWORD=conformance-secret IMAGE server /tmp/data                         # MinIO
docker run --rm -d -p 127.0.0.1:9000:9000 -e RUSTFS_ACCESS_KEY=conformance \
  -e RUSTFS_SECRET_KEY=conformance-secret IMAGE                                            # RustFS
```

Then run each half once per server:

```sh
export NOETL_CONFORMANCE_GCS_ENDPOINT=http://127.0.0.1:4443
cargo test --test object_store_conformance -- --ignored gcs_

export NOETL_CONFORMANCE_S3_ENDPOINT=http://127.0.0.1:9000
export NOETL_CONFORMANCE_S3_ACCESS_KEY=conformance
export NOETL_CONFORMANCE_S3_SECRET_KEY=conformance-secret
cargo test --test object_store_conformance -- --ignored s3_
```

A missing variable fails the test; it does not skip it.

## For runners that embed the crate

* **Do not render the config first.**  The tool renders it, and a second pass
  would evaluate braces inside data.  `task_sequence` passes it through raw,
  also when `kind` is a template that renders to `object_store`; such a `kind`
  is resolved when the task runs, so it can use the task's own `input` and what
  earlier tasks `set`.  If a template produces the whole task or
  task list of a nested sequence, that was the one render: the strings in it
  are used as they are.  Only its `kind` may still be a template.
* This applies to `object_store` only.  Every enclosing sequence renders a
  nested task of any other tool once, `kind` included, so `input` or an earlier
  `set` cannot name another tool.  If such a render fails, the enclosing
  sequence fails before any task of the nested pipeline runs.
* That failure does not matter to an `object_store` task, but this must be
  certain before the pipeline starts.  It is if the `kind` is literal, or comes
  from variables, `input`, or a `set` of an earlier task whose value does not
  depend on a result.  If the `kind` depends on a task's result, on a policy
  rule's `set`, or on a `set` that a jump may skip or replace, the sequence
  fails, and the error does not echo the template.  Without a failed render,
  such a `kind` works.
* Leave `auth` inside `ToolConfig.config`; `ToolConfig.auth` must be `None`.
* `credential_alias(config, ctx, env)` names the credential to resolve, or
  `None`.  Store the document with `ExecutionContext::set_secret` under that
  name.
* `plan(config, ctx, env)` then reports, without I/O, the host, the
  `file_path` and its direction, and the service-account file.  It uses the
  same code as the execution, so a bundle or sandbox can check them first.
* `check_keys`, `Operation` and `Provider` support strict validation without a
  second copy of the field lists.
* Use one `ObjectStoreTool` per Tokio runtime; its connection pool belongs to
  the runtime that opened it.
* To customize the HTTP client (DNS, proxy, root certificates, time limits), use
  `ObjectStoreTool::with_client(ObjectStoreClient::new(|builder| ...)?)`.  An
  already built `reqwest::Client` is not accepted: redirects, decompression and
  retries inside the client stay off, and each change keeps its own connection,
  whatever the closure sets.  The closure runs once per internal client.  It
  should not add default headers, which would go to every endpoint.
