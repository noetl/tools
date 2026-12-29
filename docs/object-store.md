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
It ignores proxy variables, follows no redirect, and removes the buckets it
creates, also when a test fails.  Run it on a development machine, not in CI.
Listings of all keys ask for two per page: a page with fewer passes, one with
more fails, so a complete list of more than two keys has taken several pages.
The one exception is a local GCS emulator that also ignores `maxResults` in a
request the suite sends without the tool.  storage-testbench does: it has no
pages, so a run against it says nothing about paging.

Unless the real cloud is opted into ([below](#real-cloud-runs)), it accepts only
loopback endpoints.  The offline tests of that opt-in and of the cleanup are in
the same test binary and are part of every `cargo test`.

### Emulators

The images it was last run with, on 2026-12-29; all four passed:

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

### Real-cloud runs

> **Every run against real GCS or S3 needs the owner's approval first.**  It
> creates and deletes buckets in a real account and costs a little money.  This
> applies to people, bots and coding agents alike.  It never runs in CI: the
> suite refuses cloud mode when `CI`, `GITHUB_ACTIONS` or a similar variable is
> set, even to an empty value.

`NOETL_CONFORMANCE_REAL_CLOUD` opts in, by provider: `gcs`, `s3` or `gcs,s3`,
written exactly so.  Any other value is an error, also `s3,gcs` or `gcs, s3`.  A provider that is not named still means its
emulator.  Naming one while its emulator endpoint is set is an error too.

| Variable | |
|---|---|
| `NOETL_CONFORMANCE_CLOUD_GCS_PROJECT` | project that gets the buckets |
| `NOETL_CONFORMANCE_CLOUD_GCS_LOCATION` | bucket location, such as `us-central1` |
| `NOETL_CONFORMANCE_CLOUD_GCS_TOKEN` | short-lived OAuth access token, without `Bearer` |
| `NOETL_CONFORMANCE_CLOUD_S3_REGION` | region, such as `eu-west-1`; not `us-east-1` |
| `NOETL_CONFORMANCE_CLOUD_S3_ACCESS_KEY`, `NOETL_CONFORMANCE_CLOUD_S3_SECRET_KEY` | S3 keys |
| `NOETL_CONFORMANCE_CLOUD_S3_SESSION_TOKEN` | only with temporary keys, which are preferable |

All but the session token are required.  Nothing ambient replaces a missing
one: not Application Default Credentials, `GOOGLE_CLOUD_PROJECT`, the gcloud
configuration, `STORAGE_EMULATOR_HOST`, `AWS_*` variables or an AWS profile.

**`us-east-1` is refused.**  The suite takes a bucket for its own only if it
certainly created it.  In every other region S3 answers 409 when an account creates a bucket
that it already has.  In `us-east-1` it answers 200 and resets the bucket's
ACLs, so if another process of the account created the bucket at the same
moment, the suite would take it for its own.  Use `us-east-2`, for example.

`read -rs` keeps a pasted credential out of the shell history and off the
screen.  Use a subshell, as here, so that nothing stays set afterwards:

```sh
# GCS.  A token of the account to act as, for example from
#   gcloud auth print-access-token --impersonate-service-account=ACCOUNT
(
  export NOETL_CONFORMANCE_REAL_CLOUD=gcs
  export NOETL_CONFORMANCE_CLOUD_GCS_PROJECT=PROJECT
  export NOETL_CONFORMANCE_CLOUD_GCS_LOCATION=us-central1
  echo 'token:'; read -rs NOETL_CONFORMANCE_CLOUD_GCS_TOKEN
  export NOETL_CONFORMANCE_CLOUD_GCS_TOKEN
  cargo test --locked --test object_store_conformance -- --ignored --nocapture --test-threads=1 gcs_
)

# S3
(
  export NOETL_CONFORMANCE_REAL_CLOUD=s3
  export NOETL_CONFORMANCE_CLOUD_S3_REGION=eu-west-1
  echo 'access key id:'; read -rs NOETL_CONFORMANCE_CLOUD_S3_ACCESS_KEY
  echo 'secret key:'; read -rs NOETL_CONFORMANCE_CLOUD_S3_SECRET_KEY
  echo 'session token (empty for none):'; read -rs NOETL_CONFORMANCE_CLOUD_S3_SESSION_TOKEN
  export NOETL_CONFORMANCE_CLOUD_S3_ACCESS_KEY NOETL_CONFORMANCE_CLOUD_S3_SECRET_KEY
  export NOETL_CONFORMANCE_CLOUD_S3_SESSION_TOKEN
  cargo test --locked --test object_store_conformance -- --ignored --nocapture --test-threads=1 s3_
)
```

The account needs these permissions.  Without the right to list, both providers
answer 403 instead of 404 for a missing object, and tests fail:

* **gcs**, on the project: `storage.buckets.create`, `.list` and `.delete`, and
  `storage.objects.create`, `.get`, `.list` and `.delete`.
* **s3**: `s3:ListAllMyBuckets`; and on `arn:aws:s3:::noetl-conf-*` and its
  objects `s3:CreateBucket`, `s3:ListBucket`, `s3:DeleteBucket`, `s3:PutObject`,
  `s3:GetObject` and `s3:DeleteObject`.

An organization policy that demands bucket settings the tool cannot send, such
as uniform bucket-level access, makes `bucket_create` fail.

**Where credentials go.**  Before each operation the suite asks the tool's own
`plan` where the request would go, and sends it only to
`storage.googleapis.com` or to `s3.<region>.amazonaws.com` (or the bucket's name
under it), over HTTPS.  Credentials are removed from failure messages.  Of a
reply that is not as expected a message has only the HTTP status, or the kind
and size of the wrong value (`a string of 16 bytes`).  A cleanup failure shows
only the operation and the HTTP status, not the provider's error code.

**Cleanup.**  Each test uses one new bucket, `noetl-conf-<random UUID>`.  The
suite changes and deletes it only if it was missing just before and the server
then said that this run created it.  The cleanup deletes every object it lists
there, whoever stored it, and then the bucket.

From then on the suite knows the bucket by its name alone.  It cannot notice
that the bucket was deleted and created again between two of its requests, and
would then change and delete the replacement.  Runs rest on the assumption that
this does not happen: that two random UUIDs are equal is negligible, and to
reuse the name, which the run prints, another actor would have to delete the
original, claim exactly that name between two requests, and give the suite's
account permission to modify the replacement.  So run it in a project or
account where nobody else touches `noetl-conf-*` buckets.

The suite stops when an answer suggests a replacement.  Once a delete was
confirmed, or got no clear answer, or any request got a 404 or no clear answer
(a timeout or a broken connection, which could hide a 404, or a server error to
a change), it only looks, and never sends another change.  This includes a 404
that could be about the object only.  Where a test asks for a missing key on
purpose, it goes on only after it has read back a marker object,
`noetl-conf-marker`, that this run stored with random content.
What is left fails the test and is reported as

* `LEFTOVER`: the bucket is this run's and could not be removed.
* `LEFTOVER?`: its creation or deletion got no clear answer, or a request got an
  unexpected 404 or failed in a way that could hide one, so that it may have
  been replaced. Check whose it is before you delete it. An unclear deletion is
  not reported if the bucket is then seen to be missing.

A run that is killed (Ctrl-C) cleans up nothing: its `creating gs://...` or
`creating s3://...` lines, shown by `--nocapture`, name the buckets to check.
GCS may keep deleted objects for its soft-delete period, 7 days by default.

**Differences from emulators.**  Cloud mode repeats a request that was answered
with 429, up to five times, because GCS limits how fast a project may create and
delete buckets and how fast one object may be replaced.  This includes the raw
upload of the gzip test.  Cloud mode also waits up to a minute for a new bucket
to be usable and for a deleted one to be seen as missing.  A new bucket that is
reported missing is not waited for: the test fails with `LEFTOVER?`, even if the
provider was only slow to show the bucket.  What must hold in the end is the same.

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
