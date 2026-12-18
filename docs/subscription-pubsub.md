# `subscription` tool — Google Pub/Sub

`kind: subscription` with `source: pubsub` talks to the Pub/Sub REST API
(`https://pubsub.googleapis.com/v1/...`) over the shared `reqwest` client.
There is no gRPC dependency.  Implementation: `src/tools/subscription.rs`
(config, validation, dispatch) and `src/tools/source/pubsub.rs` (HTTP).

| operation | REST call | purpose |
|---|---|---|
| `poll` (default) | `subscriptions:pull` (+ `:acknowledge` per `ack`) | bounded drain |
| `ack` / `term` | `subscriptions:acknowledge` | dispose deferred `ack_ids` |
| `nack` (`nak`) | `subscriptions:modifyAckDeadline` (`nack_delay_ms / 1000`, floored, so under 1000 ms redelivers now; above 600000 ms is rejected before any request) | redeliver |
| `extend` (`modify_ack_deadline`, `lease_extend`) | `subscriptions:modifyAckDeadline` | keep a lease alive |
| `publish` | `topics:publish` | publish one message or a batch |

`extend` and `publish` are only valid for `source: pubsub`.  On any other
source they fail with a configuration error
(`operation 'publish' is only supported for source: pubsub`).

## Connection, auth and resource names

These work the same way for every operation.

| field | meaning |
|---|---|
| `endpoint` | API base override.  The scheme must be `http` or `https` (any case; normalized to lower case); any other scheme (`ftp://...`) is rejected.  A value that starts with any scheme prefix (`name:`) must be exactly `http://` or `https://`, so a malformed `https:/host`, `http:host`, `https:443` or `ftp:/host` is rejected rather than read as a host named `https` / `http` / `ftp`.  A bare `host:port[/path]` (the part after the first `:` is only digits, up to the end or `/`, and the host is not `http` / `https`) gets `http://`.  An `http` endpoint is treated as an **emulator**: no `Authorization` header is ever sent, even when `auth` carries a token (emulator mode takes precedence, so no credential crosses plaintext HTTP).  A value with userinfo (`user:pass@`), a query or a fragment is rejected, and the error does not echo it.  An explicit blank or whitespace-only `endpoint` (for example an empty templated value) is a configuration error, not a fallback.  Only when `endpoint` is absent is `PUBSUB_EMULATOR_HOST` used, and when that is unset or blank too, the real API. |
| `auth` | Credential alias.  If the secret is JSON with `token` or `access_token`, that value is sent as `Authorization: Bearer ...`.  Without a token, Application Default Credentials (scope `.../auth/pubsub`) are used **only** when the endpoint is unset (the real API) or its host is `pubsub.googleapis.com` / `*.googleapis.com`.  Any other `https` endpoint without a token is a configuration error (the endpoint is not echoed): configure `auth` with a token, so ambient credentials are never sent to a templated host.  Emulator (`http`) endpoints stay anonymous. |
| `project` | GCP project for short `subscription` / `topic` names. |
| `subscription` | Full `projects/<p>/subscriptions/<s>`, or a short `<s>` combined with `project`.  Required for `poll` / `ack` / `nack` / `term` / `extend`, **not** for `publish`. |
| `topic` | Full `projects/<p>/topics/<t>`, or a short `<t>` combined with `project`.  Required for `publish`. |
| `timeout_ms` | Client deadline for `publish` / `extend`.  Unset or `0` uses the default: 30000 ms for `publish` and 10000 ms for `extend`.  Larger values are honored up to a cap of 600000 ms.  For `poll`, `timeout_ms` is the pull wait instead: capped at 5000 ms, and on real Pub/Sub always 5000 ms (lower values are raised), see [`poll`](#poll).  For `publish` / `extend`, the deadline covers the whole call: credential acquisition (ADC), the request and reading the response.  **If a `publish` times out, you cannot tell whether it happened:** the server may already have accepted the messages, so retrying the step can publish them twice.  Make consumers idempotent, for example by deduplicating on an attribute. |

For `source: pubsub, operation: publish`, a top-level key that looks like a
misspelled publish field is rejected rather than silently dropped; the error
does not echo the key.  A key counts as a misspelling when its normalized form
(lower case, `_` / `-` / `.` removed) is a typo of `data`, `attributes`,
`ordering_key`, `data_encoding`, `messages`, `message` or `topic`, or an
abbreviation covering about half of one of them (for example `orderingKey`,
`atributes`, `atribues`, `ordring_key`, `data_encding`, `msgs`, `dta`).  The
allowed Damerau-Levenshtein distance is 2 for the long fields, 1 for fields of
up to 8 characters (or keys of up to 4), and for `data` only an insertion,
deletion or transposition; so `date`, `org`, `message_id` and `topic_id` are
not misspellings.  Top-level `payload`, `body` and `headers` are always
rejected for a Pub/Sub publish (they are not publish fields and would
otherwise be dropped, publishing a different message).  Without the opt-in
[provenance handshake](#provenance-aware-validation-opt-in), every other unknown key is ignored, as for every other operation:
keys the worker adds (`kind`, a defaulted `args`), step-envelope fields the
author declares and the worker only reads (`sink`, `name`, ...)
and fields it merges in from a credential (`scopes`,
`service_account_json`, service-account JSON fields such as `type`,
`private_key`, `token_uri`; NATS / Kafka connection fields) never cause a
failure.  The config fields above and these known envelope / credential keys
are never treated as misspellings.

The tool validates names before it sends anything, so a templated value
cannot inject URL syntax (`?`, `#`, `/`, `..`, percent-escapes) into the
request path.  A full path must be exactly
`projects/<project>/<topics|subscriptions>/<name>`, and every segment is
checked:

- **Topic and subscription ids** start with an ASCII letter and contain 3
  to 255 characters of `[A-Za-z0-9-_.~+]` (Google's naming rules).  They
  must not start with `goog`.  Google also allows `%`, but this tool rejects
  it so that a name cannot carry an encoded sequence such as `%2F`.
- **Project ids** start with a lowercase letter or a digit and contain only
  `[a-z0-9-.:]`, which also allows domain-scoped ids such as
  `example.com:my-project`.  The limit is 128 characters.

Error messages are redacted.  Validation errors name the field (and the
message / attribute index) and the expected form but never echo a rejected
value: not the topic / subscription / project / endpoint, `source`,
`operation`, `ack`, `data_encoding`, `data`, unknown batch keys, attribute keys or
values, or `ordering_key`.  A config field of the wrong type (for example a string
in `ack_deadline_seconds`, `timeout_ms`, `batch` or `ack_ids`) is reported as
`Invalid subscription config (data error: ...)` with only the serde error
category (and line / column when known); the serde message, which can
contain the rejected value, is dropped.  Transport errors go through
`redact::reqwest_error` and are then rendered with no URL at all (no
endpoint, host, port or resource path).  A non-2xx response body is never
echoed: at most 64 KB of it is read, and if it is a Google error envelope
(`{"error":{"code","status",...}}`) only a `status` that is exactly one of the
17 canonical `google.rpc.Code` names (`PERMISSION_DENIED`, `NOT_FOUND`, ...)
is kept, emitted as the tool's own string, plus a numeric `code` only when it
is a gRPC code `0..=16` (Google's REST envelope usually carries the HTTP status
there, which is already in the message, so it is dropped), for example
`HTTP 403 Forbidden: PERMISSION_DENIED`.  Any other status is reported as
`<unrecognized error status>`.  The server `message` and `details` are
dropped.  Any other body, or one over 64 KB, is reported by length only.
This module never logs tokens or dependency error text (but see the
`gcp_auth` note below, which has pre-existing logging of its own).  An ADC credential failure (no credentials, an
unreadable key file, a failed token-endpoint call) is reported only as
`subscription[pubsub] failed to obtain GCP credentials (ADC)`: the error text
from the GCP auth library, which can include the credential's token URI or
the token endpoint's response, is dropped.  Logging done inside that
dependency (`gcp_auth` emits `tracing` events of its own) is outside this
tool's control; keep its log target below `debug` / `warn` in production if
that matters.

## `poll`

`timeout_ms` for `poll` is how long the pull may wait for messages.  It is
capped at 5000 ms, and the effective value depends on the endpoint:

| endpoint | effective `timeout_ms` | pull budget | whole poll |
|---|---|---|---|
| real Pub/Sub (no `endpoint`, or an `https://` `endpoint` / `PUBSUB_EMULATOR_HOST`) | always **5000** | 5.5 s | 6 s |
| emulator (a plaintext `endpoint` / `PUBSUB_EMULATOR_HOST`: bare `host:port` or `http://`) | the configured value, including `0` (at most 5000) | `timeout_ms + 500` ms | `timeout_ms + 1000` ms |

Only a plaintext value counts as the emulator.  An `https://` value in
`endpoint` or `PUBSUB_EMULATOR_HOST` is treated as real Pub/Sub and gets the
5000 ms floor.

On real Pub/Sub, a value below 5000 is **raised** to 5000 (a warning is logged
once per source the first time this happens; the single-shot `subscription`
tool builds a new source for every step run, so there the warning repeats on
each run of the step), and a value above it is
**truncated** to 5000.  Set `timeout_ms: 5000`, or leave it unset; `10000`
does not wait any longer.  The floor exists because a shorter synchronous
pull against real Pub/Sub can lease the messages and release them without
delivering them: the poll returns an empty drain, the backlog stays put, and
nothing errors (noetl/tools#57).  It applies to every caller, including a
worker runtime that passes its own `timeout_ms`.  The cost is only on an
empty subscription, which now waits the full window; messages that arrive
are returned at once.

In the bounds below, `timeout_ms` is the **effective** value from the table
above.  Credential lookup and the `pull` are bounded by `timeout_ms + 500` ms
(the buffer lets the server's own short wait return first; on the emulator
only, `timeout_ms: 0` is therefore still a usable 500 ms pull, while real
Pub/Sub raises `0` to 5000).  The whole poll is bounded by `timeout_ms + 1000`
ms, which reserves at least 500 ms for the in-drain `acknowledge` under
`ack: on_success` / `auto`.  Any 2xx acknowledge counts
as success, whatever its body.

If the in-drain acknowledge fails or times out, the batch is **not**
discarded: the result still has `messages`, with `acked: false`, the
`ack_ids` filled in, and an `ack_error` string carrying the redacted reason
(for example `acknowledge timed out after 512 ms` or
`acknowledge HTTP 403 Forbidden: PERMISSION_DENIED`).  A timed-out
acknowledge may still have reached the server.  Ack the ids out of band
(`operation: ack`) or let them redeliver, and keep consumers idempotent.
`ack_error` is present only when the in-drain acknowledge failed.

Server-returned `ackId` and `messageId` values are validated before they are
used or copied into output: an `ackId` over 4096 bytes or a `messageId` over
1024 bytes, either containing whitespace or control characters, `://`, a
parseable URL, or the bearer token that was sent (and a credential-shaped
`messageId`, as for `publish`) fails the poll with an error that names only
the index and field, never the value.  Nothing from that batch is
acknowledged, so the messages redeliver.  Opaque ackId characters such as
`-`, `_`, `+`, `/`, `=` and `:` (emulator ackIds look like
`projects/p/subscriptions/s:1`) are accepted.

## `publish`

```yaml
# Single message: a string payload, sent as its UTF-8 bytes
- step: emit
  tool:
    kind: subscription
    source: pubsub
    operation: publish
    topic: projects/my-project/topics/orders
    data: "order 42 created"

# JSON payload, attributes, ordering key, short topic name
- step: emit_json
  tool:
    kind: subscription
    source: pubsub
    operation: publish
    auth: pubsub_token            # optional; ADC otherwise
    project: my-project
    topic: orders
    data: { order_id: 42, total: 9.5 }
    attributes: { kind: order.created, tenant: acme }
    ordering_key: customer-7      # the subscription needs enableMessageOrdering

# Batch (max 1000 messages per call)
- step: emit_batch
  tool:
    kind: subscription
    source: pubsub
    operation: publish
    project: my-project
    topic: orders
    messages:
      # one publish = one ordering key: all entries share it (or all omit it)
      - data: { order_id: 1 }
        attributes: { kind: order.created }
        ordering_key: customer-7
      - data: "plain text"
        ordering_key: customer-7
      - data: "eyJyYXciOnRydWV9"   # already base64
        data_encoding: base64
        ordering_key: customer-7
      - attributes: { kind: heartbeat }   # attributes only, no data
        ordering_key: customer-7

# Emulator
- step: emit_local
  tool:
    kind: subscription
    source: pubsub
    operation: publish
    endpoint: localhost:8085
    topic: projects/noetl-test/topics/orders
    data: { hello: world }
```

| field | type | notes |
|---|---|---|
| `topic` | string | required |
| `data` | any JSON | Encoded according to `data_encoding`.  Mutually exclusive with `messages`. |
| `data_encoding` | `utf8` (default; aliases `text`, `utf-8`) \| `json` \| `base64` | `utf8`: a string is sent as its UTF-8 bytes, and any other value as compact JSON.  `json`: always compact JSON, so `"a"` is sent as `"a"` with the quotes.  `base64`: `data` must be a string that is already valid base64: standard or URL-safe alphabet, padded or unpadded.  It is re-encoded as canonical standard padded base64 before sending.  At the top level this is also the default for every entry in `messages`. |
| `attributes` | map string → string | Values that are not strings are **rejected**, not coerced.  At most 100 attributes per message; keys at most 256 bytes, values at most 1024 bytes.  Keys starting with `goog` (any case) are reserved by Pub/Sub and rejected. |
| `ordering_key` | string | Sent as `orderingKey` (an empty string means none).  At most 1024 bytes. |
| `messages` | array of `{data, attributes, ordering_key, data_encoding}` | Batch of 1 to 1000 entries.  Unknown keys are rejected.  With `messages`, set `attributes` and `ordering_key` on each message; the top-level forms are rejected.  Every entry must have the same effective `ordering_key` (all the same, or all none); a mixed batch is rejected, as Pub/Sub requires. |

All publish limits (1000 messages, 100 attributes, 256-byte keys, 1024-byte
values, no `goog`-prefixed keys, 1024-byte ordering keys, and a
10,000,000-byte JSON-encoded request) are checked before any request is sent.

Every message needs non-empty `data` or non-empty `attributes`, because
Pub/Sub rejects a message that has neither.  If an encoded payload is empty
(`data: ""`), the message is treated as having no data.

Response:

```json
{
  "status": "success",
  "source": "pubsub",
  "operation": "publish",
  "topic": "projects/my-project/topics/orders",
  "message_id": "1234",
  "message_ids": ["1234"],
  "published_count": 1,
  "metrics": { "noetl_subscription_messages_published_total": 1, "source": "pubsub" }
}
```

`message_ids` are in request order.  The response must carry a `messageIds`
array with exactly one non-empty string per message sent, each a plausible
id: at most 1024 bytes, no whitespace or control characters, not URL-like
(`://`, a parseable URL, or `@` with `:`), not credential-shaped (`ya29.`,
`Bearer`, a JWT) and not containing the bearer token that was sent.  Ids need
not be numeric.  The 2xx body is read up to a fixed cap (about 1 MB).  Otherwise the call
is an error that reports only the count, index or JSON type (never an id
value) and notes that the messages may still have been published, since the
server answered 2xx.  The same note is attached to the other `publish`
failures whose outcome is unknown: timeouts, transport errors after the
connection was made (for example a connection reset while reading the
response), a 2xx body that is not valid JSON, and HTTP responses with status
5xx (`500`, `502`, `503`, `504`, ...), `408` or `499`.  It is not attached to
other 4xx responses (`400`, `401`, `403`, `404`, `413`, `429`, ...), which
reject the request, nor to connect errors (connection refused, DNS or TLS
handshake failure), where nothing reached the server.

Those unknown-outcome failures are `ToolError::AmbiguousSideEffect` (shown as
`Execution failed: ...`), which is **never retried** by a step `retry:`
block, so a retry cannot republish messages that may already be committed.
Retry such a publish yourself only if consumers deduplicate.  Failures known
to happen before anything was sent (connect errors, configuration and
validation errors) and definitive 4xx rejections keep their usual retry
classification.

## Provenance-aware validation (opt-in)

Stage 1 of [noetl/tools#141](https://github.com/noetl/tools/issues/141).
This check runs **only** when the caller uses the out-of-band handshake.
Nothing in the config map turns it on, and `Tool::execute` /
`ToolRegistry::execute` / `execute_from_config` behave exactly as described
above: unknown keys are ignored, apart from the misspelling check and the
`payload` / `body` / `headers` denylist.

### Handshake (for the worker)

The stage-2 worker contract has three steps, in this order:

```rust
use noetl_tools::provenance::{check_credential_claims, ConfigProvenance};

// 1. Record claims while building the raw map.
let provenance = ConfigProvenance::v1()            // handshake version 1
    .worker_inserted("args")                       // only if the worker inserted it
    .credential_injected("private_key");           // EVERY key the credential merge added

// 2. Preflight on the RAW merged map, immediately after the credential merge
//    and before anything else reads the map.
check_credential_claims(&tool_config_value, &provenance)?;

// 3. Only now: provider-policy extraction, `ToolConfig` deserialization,
//    sink inspection, then dispatch with the same provenance.
let tool_config: ToolConfig = serde_json::from_value(tool_config_value)?;
registry.execute_from_config_with_provenance(&tool_config, &ctx, &provenance).await?;
// or, with the Tool trait in scope and a tool value:
// tool.execute_with_provenance(&tool_config, &ctx, &provenance).await?
```

- `ConfigProvenance` cannot be serialized or deserialized. Only Rust code
  can build it, so a playbook, the server or a credential cannot forge one.
- Version: `ConfigProvenance::CURRENT_VERSION` is `1`. Any other version
  (`ConfigProvenance::with_version(n)`) fails with the generic configuration
  error `unsupported config provenance handshake version`. This applies to
  the preflight, to every `subscription` operation and to the
  `task_sequence` boundary, and nothing falls back to the legacy behavior.
  The **root** version is authoritative: `for_task` hands each child (and,
  recursively, its own task entries) the parent's version, so a child
  recorded with another version can neither downgrade an unsupported root
  nor change a supported one.
- `credential_injected`: record **every key the credential merge
  inserted**, even if a later step lifts it out of the map (`retry`,
  `timeout` and an `auth` block are lifted by `ToolConfig`
  deserialization; `on_provider_error` is removed by provider-policy
  extraction; a `task_sequence` sub-spec's `retry` and `auth` block are
  lifted by the sequence). Record the claims **from each actual successful
  insertion**, not by comparing against the author's original config: the
  merge first removes the `auth` and `credential` alias fields
  (`apply_credential`) and only then copies the credential data with
  `or_insert` (`apply_source_credential`), so credential data can reinsert
  `auth` (including a typed `auth` block) or `credential` even though the
  author wrote that name. Such a reinserted `auth` / `credential` **must**
  be claimed (and is then rejected by the preflight with the fixed
  credential error), otherwise the typed-`auth` normalization would treat
  credential data as the author's. Apart from those two alias fields, the
  merge never overwrites, so any other key the author already set is the
  author's key and is not claimed. A credential claim is judged whether or
  not the key is still visible: a claim for a key outside the inert set
  always rejects. Stage 2 must test that a Pub/Sub credential whose data
  carries `auth` gets the claim and the preflight's fixed rejection.
- `worker_inserted` covers only keys the worker itself adds (`kind`, a
  defaulted `args`). `sink`, `name` and the other step-envelope fields are
  author-declared (the worker only reads `sink`), so the worker must never
  record `worker_inserted("sink")`; `sink` is allowed on its own.
- `worker_inserted`: record a key only when the worker actually inserted it.
  This claim is matched against the map the tool receives
  (`ToolConfig.config`); a `worker_inserted` claim for a key that is not in
  that map is ignored (for example `kind`, which `ToolConfig` lifts out).
- **Why the preflight must run first.** The worker acts on several fields
  before the tool sees the config: it extracts `on_provider_error`, lifts
  `retry` / `timeout` / `auth` during `ToolConfig` deserialization (a
  malformed `retry` fails there with a parse error that can include the
  value), marks the step sink-pending from `sink`, and the registry applies
  `retry` around the dispatch. `check_credential_claims` rejects a
  credential-supplied control field with the fixed generic credential error
  before any of that, so the field never takes effect. The tool-side check
  at dispatch is defense in depth and applies the same rule.
- Preflight scope: a config that is, or may be, a Pub/Sub publish
  (`kind: subscription`, unless `source` or `operation` is a literal other
  than `pubsub` / `publish`; a templated value is enforced). A credential
  claim for `kind` is rejected for **every** config, before `kind` is even
  looked at, at the root and at every nested `task_sequence` entry, so a
  credential-filled `kind` of any value cannot steer the scope test. A
  credential claim for `source` or `operation` on a `subscription` config is
  always rejected. Other configs (NATS, Kafka, `http`, ...) are otherwise
  not checked in stage 1.
- `task_sequence`: attach each pipeline entry's provenance with
  `.task(index, label, child)`. The preflight and the task-sequence tool
  both walk the pipeline (a bare array, or `tool_config`, else `tasks`) and use
  `provenance.for_task(index, label)` for entry `index` with label `label`,
  recursing into nested `task_sequence` specs. The task-sequence tool runs
  the preflight on its raw sub-specs before it lifts or dispatches
  anything. An entry without a matching child gets an empty provenance with
  the root's version. That is strict, not legacy. A child's
  `worker_inserted` claims describe the sub-spec map after `kind`, `set`
  and `spec` are removed and an `auth` block and `retry` are lifted out.
  Credential claims on the `task_sequence` envelope itself follow the same
  inert-only rule.

### Validation before rendering

Under the handshake, a `subscription` config that is or may become a Pub/Sub
publish is checked on its **raw** keys before any of its values is rendered
(rendering never changes keys):

- If `source` / `operation` are the literals `pubsub` / `publish`, the rules
  below run on the raw map first. If either is a template (and neither is a
  literal other value), only those two values are rendered first; when they
  render to `pubsub` / `publish`, the rules run on the raw map before
  anything else is rendered. Otherwise the config is not a publish and is
  rendered as usual.
- Only then are the values rendered. A credential-claimed key (inert
  credential material that publish never reads) is **not rendered**; it is
  passed through verbatim, so its value is never evaluated as a template.
- **Every** template failure under the handshake, in `subscription` and
  `task_sequence` at every nesting level, whatever the config's source,
  operation or shape (a publish field, a worker-inserted key, a templated
  `source` / `operation`, a non-publish config, a template-valued whole
  config, a nested entry's templated `kind` or `tool_config` / `tasks`, an
  `input`, a `set:` or policy-rule `set:` expression, or a dispatched
  sub-tool's own second render of a value the sequence already rendered), is
  the one fixed `ToolError::Template` error `a config value failed to render
  (the template and the error detail are not echoed under the provenance
  handshake)`. It
  never includes a key, the template text or the template engine's message.
  This covers shapes that become a Pub/Sub publish only once rendered.
- The rendered map is checked again by the same rules.
- `task_sequence`: the boundary runs the raw check for every pipeline entry
  that is literally a publish, recursively through nested sequences and per
  `for_task(index, label)`, before anything in the pipeline is rendered or
  dispatched (so one bad entry rejects the pipeline before an earlier entry
  runs). An entry with a templated `source` / `operation` is checked when
  it is reached, after its `input` is resolved and before its other values
  are rendered. An entry that only becomes a publish once an outer sequence
  renders its `kind` or pipeline container is different: the outer sequence
  renders that inner tree as a whole (ordinary descendant values included),
  and the strict check runs at the inner boundary, after that outer render,
  when the inner sequence is dispatched. Such dynamically shaped entries are
  protected by the fixed redaction of every render failure, not by
  validation before rendering.
- Nested sequences: an outer sequence renders an inner sequence's whole
  config before the inner one runs. Under the handshake it keeps every key
  that a descendant entry's provenance (matched by `for_task(index, label)`
  at each level, through entries whose literal `kind` is `task_sequence`)
  claims as credential-injected verbatim, so a claimed inert credential
  value is never evaluated at any level and a nested publish behaves like a
  direct one. Everything else renders as before.
- Without the handshake, rendering and its error messages are exactly as
  before (MiniJinja's own error text).

### Rules (`source: pubsub`, `operation: publish` only)

The checked key set is the config map's keys (raw before rendering, then
rendered). When `ToolConfig.auth`
holds an `auth:` block, the set also includes `auth`: the block and the
string alias both count as the one field `auth`. Each key must pass:

1. **Credential-injected keys** are allowed only if they are *inert
   credential material* (`PUBSUB_INERT_CREDENTIAL_KEYS`): the bearer shapes
   `token` and `access_token`, the `service_account_json` carrier, and the
   fields of the two Google credential files the crate's ADC library
   understands: `service_account` (`type`, `project_id`, `private_key_id`,
   `private_key`, `client_email`, `client_id`, `auth_uri`, `token_uri`,
   `auth_provider_x509_cert_url`, `client_x509_cert_url`, `universe_domain`)
   and `authorized_user` (`client_secret`, `refresh_token`,
   `quota_project_id`, `account`). A credential may **not** set `source`,
   `operation`, `auth`, `timeout_ms`, `project`, `endpoint`, `topic`,
   `data`, `data_encoding`, `attributes`, `ordering_key`, `messages`, `sink`
   or any other key (including `scopes`, `url`, `brokers`,
   `emulator_host`, and the lifted envelope fields `kind`, `retry`,
   `timeout` and `on_provider_error`). Every credential claim is checked,
   even for a key that is no longer in the map. A worker-inserted claim
   does not override this.

   These keys are **tolerated, not used**. The worker copies every field of
   a `pubsub` credential into the tool config, so this set exists only so
   that existing credentials keep working once the worker turns on the
   handshake. `publish` never reads any of them. It authenticates only with
   the `token` / `access_token` of the context secret named by `auth`, or
   with ambient Application Default Credentials. A top-level `token` is the
   NATS field and only the `nats` source reads it. `project_id` is not
   `project`. None of these keys changes the topic, the message, the
   endpoint or the timeout. If a later stage passes credential fields to
   the publish authentication, this set must be derived again from what
   that code reads.
2. **Publish fields and envelope:** `source`, `operation`, `auth`,
   `timeout_ms`, `project`, `endpoint`, `topic`, `data`, `data_encoding`,
   `attributes`, `ordering_key`, `messages` and `sink`.
3. **Worker-inserted keys** (`worker_inserted`), for example a defaulted
   `args`.
4. **Any other key is rejected.** This includes `content`, `value`,
   `msg_body`, an `args` written by the author and a credential field
   that has no credential claim.

The misspelling and denylist check above runs first, unchanged. Errors are
fixed strings that never include the offending key or its value.

## `extend` (lease extension)

Use this after `poll` with `ack: defer` when processing may take longer than
the subscription's ack deadline.  It resets the lease to
`ack_deadline_seconds` from now, so the messages are not redelivered in the
meantime.  `0` releases the messages for immediate redelivery, the same as
`nack`.

```yaml
- step: drain
  tool:
    kind: subscription
    source: pubsub
    operation: poll
    subscription: projects/my-project/subscriptions/orders-worker
    ack: defer

- step: keep_lease
  tool:
    kind: subscription
    source: pubsub
    operation: extend             # or modify_ack_deadline / lease_extend
    project: my-project
    subscription: orders-worker
    ack_ids: "{{ drain.ack_ids }}"
    ack_deadline_seconds: 120

- step: done
  tool:
    kind: subscription
    source: pubsub
    operation: ack
    subscription: projects/my-project/subscriptions/orders-worker
    ack_ids: "{{ drain.ack_ids }}"
```

| field | type | notes |
|---|---|---|
| `subscription` | string | required (full path or short name + `project`) |
| `ack_ids` | array of string | handles from an `ack: defer` poll.  The JSON-encoded `extend` / `ack` / `nack` / `term` request must not exceed Pub/Sub's 512 KB (524288-byte) limit; a larger one is rejected before any request is sent. |
| `ack_id` | string | a single handle, merged with `ack_ids`.  `extend` needs at least one id between the two fields.  `ack` / `nack` / `term` also accept `ack_id`, but with no ids at all they succeed without doing anything. |
| `ack_deadline_seconds` | integer | required, `0..=600` |

Response:

```json
{
  "status": "success",
  "source": "pubsub",
  "operation": "extend",
  "subscription": "projects/my-project/subscriptions/orders-worker",
  "requested": 2,
  "extended": 2,
  "ack_deadline_seconds": 120,
  "errors": [],
  "metrics": { "noetl_subscription_messages_extended_total": 2, "source": "pubsub" }
}
```

`operation` is always `"extend"`, whichever alias was used.  There is no
`disposed` field: `modifyAckDeadline` only changes leases, it does not
acknowledge or dispose of messages.

## Persistent source (continuous runtime)

noetl/tools#143.  The bounded `poll` above issues one synchronous
`subscriptions:pull` per call, bounded by the poll window.  When real Pub/Sub
answers after that window, the messages it leased for that pull are lost until
their ack deadline expires: the drain is empty while the backlog stays put
(the root cause behind noetl/tools#57).  The 5 s floor makes this rare; it
cannot make it impossible, because the network latency is not bounded by the
worker-slot rule.

A **persistent source** removes the coupling.  It is a Rust API for the
worker's continuous runtime, not a playbook operation: the `subscription`
tool, `build_source`, `SubscriptionConfig` and the bounded `poll` are
unchanged.

```rust
use std::time::Duration;
use noetl_tools::tools::build_persistent_source;
use noetl_tools::tools::source::{AckMode, PersistentConfig, PollOptions, ShutdownMode};

let mut cfg = PersistentConfig::default();      // #[non_exhaustive]: assign fields
cfg.max_outstanding_messages = 50;              // keep <= the worker's in-flight limit
let src = build_persistent_source(&sub_cfg, &ctx, cfg)?;   // inside a Tokio runtime

// The run loop is unchanged: it takes a &dyn SourceClient.
run_loop(src.as_source_client()).await;          // poll(defer) / ack as today

src.pause().await;                               // PAUSED
src.resume().await;                              // RUNNING
let report = src.shutdown(ShutdownMode::NackBuffered, Duration::from_secs(5)).await;
let (stats, health) = (src.stats(), src.health());
```

`build_persistent_source(cfg, ctx, persistent)` reads the same fields as the
bounded source (`subscription`, `project`, `endpoint`, `auth`, the emulator
rules and the ADC-only-to-Google-hosts rule all apply).  `batch`,
`timeout_ms` and `ack` are ignored there: they are per-`poll` options.  It
does no I/O, returns `Arc<dyn PersistentSource>`, and returns a
`Configuration` error (never panics) outside a Tokio runtime, for any source
other than `pubsub`, and in a build without the `pubsub` feature.

**No new Cargo feature.**  The REST long-pull adds no dependency, so it is
compiled under the existing `pubsub` feature (on by default) and covered by
CI.  The trait and the config / stats / health / shutdown types are compiled
in every feature set.  Opt-in is at runtime: nothing runs unless
`build_persistent_source` is called (the worker's `mode: persistent`).  The
name `pubsub-streaming` is reserved for a future gRPC StreamingPull transport,
which would add dependencies and be off by default.

### How it works

One driver task per source keeps a long-pull open (`{"maxMessages": n}`, no
`returnImmediately`, client deadline `pull_timeout`, default 60 s), buffers
what arrives, extends leases and forwards acks.

- **`poll`** only drains the local buffer, FIFO.  It waits at most
  `min(timeout_ms, 5000)` for the first message and returns as soon as at
  least one is buffered (it does not wait to fill `batch`).  There is **no
  5 s floor**: the floor protects a *network* pull, and this wait only
  watches memory, so the worker's 1 s default is fine.  Messages have exactly
  the bounded drain's shape (same normalizer).  Lease expiry and hand-out
  are one step under the same lock: `poll` first evicts every buffered
  message whose lease lapsed or reached `max_lease` (leaving the `max_lease`
  nack to the driver), and only hands out messages whose lease is still
  valid at that instant, so it never returns an already-expired ack id.
  FIFO is strict: if the oldest buffered message is temporarily not
  deliverable (its assumed 10 s lease ran out while its receipt modAck is
  still in flight), `poll` hands out nothing behind it and waits until that
  extension resolves (success: it is delivered first; failure: it is
  evicted and the next one is delivered).  The same holds for a buffered
  message acked or nacked through `ack()` before it was polled: it keeps
  its place while that settle is pending and `poll` hands out nothing
  behind it until the settle resolves; it then leaves the buffer once the
  settle is confirmed (the next one is delivered), or is delivered in its
  original place, before every later message, if it fails (see
  *Settling*).
- **`ack` modes on `poll`:**

  | `ack` | behaviour |
  |---|---|
  | `on_success` / `auto` | ack through the handle and wait up to 1 s for confirmation: `acked: true`, or `acked: false` with `ack_ids` and a redacted `ack_error` (on timeout it says the ack may still apply).  Whole poll ≤ `timeout_ms + 1 s`, the same bound as today. |
  | `defer` | `ack_ids` surfaced; the handle keeps extending the leases until they are settled or `max_lease` is reached. |
  | `manual` | `ack_ids` surfaced; released from lease management (no further extension, no nack, no ack).  If the handle had already set the message's lease (the receipt modAck, or an extension while it was buffered), it first resets it with `modifyAckDeadline(10)` (Pub/Sub's minimum ack deadline), sent only after any in-flight extension of that id completes, so the message redelivers about 10 s **after the reset succeeds** — not after the longer lease.  With an extension in flight that is up to `settle_timeout` + 10 s after the poll.  A failed reset is retried after 1 s, doubling to at most 30 s, and the message keeps counting as outstanding until a reset is confirmed; if it never is, the reset is given up once the lease the handle set (or the window of an extension with an unknown outcome, see *modAck ordering*) has ended — the message then redelivers at that point — and counted in `releases_unconfirmed`.  A message whose lease the handle never set (`receipt_modack: false`, handed out before its first extension) is dropped at once and redelivers at the subscription's ack deadline, as with the bounded drain. |
  | `none` | as `manual`, but no `ack_ids` are surfaced. |

- **`ack(ids, disposition)`** goes through the handle: `ack` / `term` →
  `acknowledge`, `nack {delay_ms}` → `modifyAckDeadline(delay_ms / 1000)`
  (`delay_ms` above 600000 is rejected before any I/O).  Duplicates within a
  call are collapsed; ids the handle does not know (another process's, or
  already expired) are forwarded anyway.  Settles are batched
  opportunistically: while one request is in flight, everything that
  arrives is sent together next (chunked under the 512 KB limit).  A batch
  has one deadline, `settle_timeout` from its start, for all of its chunks:
  they are sent at most 4 at a time (all `acknowledge` chunks before the
  `modifyAckDeadline` ones), each with the time left as its own deadline,
  and a chunk not yet sent when that deadline passes fails without being
  sent (definitive: no fence).  Each chunk's outcome is applied as soon as
  it completes, and a caller is answered once all of its ids are resolved.
  Each caller waits up to `settle_timeout + 1 s` and gets the redacted error
  of its own chunk.  The path to the driver is bounded: at most 1024 settle
  calls wait in its channel and, while it runs, 1024 in its queue; at
  shutdown it admits at most 1024 more already-sent calls into its queue
  (stopping at the shutdown deadline), which then holds at most 2048 (memory
  stays bounded) — with `NackBuffered` it closes the channel first, so later
  callers go straight to the direct path below; further callers wait
  (within their own deadline) for room, and get an error saying nothing was
  sent if none frees up in time.  After shutdown, `ack` calls Pub/Sub
  directly, so a late ack is never refused; those calls go through the
  same per-id ordering and fences as the driver (below).  Their chunks are
  attempted sequentially within the caller's deadline — ids still
  outstanding on this handle are split from foreign ids before any per-id
  ordering wait, wait for their own turn and are sent first, then foreign
  ids wait for theirs and are sent in their own chunks — and once that
  deadline has passed the remaining chunks fail without being sent.  A
  `NackBuffered` shutdown waits only for the local ids (their ordering wait
  and their chunks), not for the foreign ones or for an earlier pending
  request of a foreign id.  These calls update `acked`, `nacked`,
  `fenced_nacks`, `settle_errors` and `unknown_settles` by the same rules,
  and the caller gets the combined outcome of all its chunks.
- **modAck ordering.**  Every `modifyAckDeadline` — the receipt modAck and
  extensions, the handle's own releases (`max_lease` nacks, `manual` /
  `none` resets), every `ack(.., nack)` with or without a delay, and direct
  calls after shutdown — is recorded per id in one coordinator that lives
  as long as the handle.  Each `ack(.., nack)` takes a per-id *ticket* when
  it is submitted — in the same step as it enters the settle channel, or,
  once the channel is closed, before its direct call — so a direct call is
  always ordered after every nack the driver already accepted.  A
  `modifyAckDeadline` for an id — even one no longer tracked — is only sent
  once every earlier ticket of that id has resolved, whether it is queued in
  the driver, in flight or a direct call (nacks of one id keep their
  submission order across the shutdown transition, and concurrent direct
  nacks after shutdown wait for each other), and no extension is started
  for an id with a nack pending or being settled.  When the driver stops,
  a nack it still holds unsent is handed back to its caller with its ticket
  and sent directly in its original place; one it had sent is abandoned
  (fenced, reported as not confirmed).  Driver teardown never ends a direct
  call's ticket.  So a positive request can never complete after, and
  undo, a later nack.  Acks need no ticket: an acknowledged message cannot
  be revived by a later `modifyAckDeadline`, and a nack after an ack has
  nothing to undo.
- **Unknown outcomes.**  A positive `modifyAckDeadline` (an extension, a
  reset, or a nack with a delay) that times out client-side, fails on the
  transport after the request stage began, or gets a retryable HTTP status
  (5xx, 408, 409, 429, 499 — possibly from a proxy after Pub/Sub applied it)
  may still be applied by Pub/Sub later — after a nack.  A status that
  rejects the request (400, 401, 403, 404, other 4xx), a connect failure or
  connect timeout (DNS, TCP, TLS), a request that could not be built, and
  running out of time while acquiring credentials (nothing was sent) are
  definitive.  `settle_timeout` is one deadline over credential
  acquisition, connecting and the request, enforced by the transport, which
  alone knows whether the request stage had begun; the driver does not race
  it with a second deadline of its own (only a backstop 1 s later, for a
  transport that ignores its deadline, treated as unknown), so a
  credential-stage timeout stays definitive end to end and leaves no fence.
  Connecting is bounded by its own timeout of `settle_timeout / 2`, and a
  request is only started while the time left exceeds that by at least
  100 ms (otherwise it fails at once, not sent), so a connection stall
  always ends in a definitive connect timeout before the request deadline
  and leaves no fence either.  A direct `ack`
  after shutdown hands the transport the shorter of `settle_timeout` and
  its own remaining time the same way.  The ids of an unknown outcome are fenced until the
  deadline it asked for has conservatively elapsed (`sent + settle_timeout
  + 1 s + seconds + 5 s`).  A nack of a fenced id is still sent, but is **never
  reported as cleanly applied**: `ack(.., nack)` returns a redacted error
  saying an earlier `modifyAckDeadline` may still apply and delay
  redelivery (counted in `fenced_nacks`, not `nacked`).  A source release of
  a fenced id stays outstanding and is re-sent when the fence ends (or given
  up at the end of the known lease).  Requests abandoned by a shutdown that
  ran out of time, or by a cancelled `ack` after shutdown, are fenced the
  same way.  A confirmed ack clears its id's fence.  Fences outlive the
  driver and are bounded:
  - in time: each ends ≤ `settle_timeout` + 1 s + 600 s + 5 s after its
    request was sent and is pruned then — by the driver while it runs, and
    after it exited by a small timer task that runs only while fences
    remain (it re-arms when a fence ending earlier is added, is woken when
    an ack clears a fence, holds no strong reference to the source and
    exits with the last fence or when the handle is dropped);
  - in space: at most 10,000 ids are fenced individually.  A fence beyond
    that is never dropped: it is folded into one *overflow fence* that
    applies to **every** id until it ends, so in that window every nack is
    conservatively reported as unconfirmed and every source release waits.
- **Settling.**  A settled id stays outstanding (counted in
  `outstanding_messages` / `outstanding_bytes`, no longer extended) until
  Pub/Sub confirms the request; its prior state is kept.  Overlapping
  settles of one id are counted: the first one that succeeds removes it,
  whatever the others do.  Only once every pending settle of it failed does
  the failure apply, restoring the prior state exactly: a pending `manual`
  / `none` reset or `max_lease` nack is restored with its retry schedule and
  retried (a release that failed meanwhile is retried too; one confirmed
  meanwhile is done); if an `ack` / `term` failed, a handed-out message
  goes back under lease management (it keeps being extended and can be
  acked again) and a buffered one stays in place in the buffer; if only
  nacks failed it is dropped from lease management (it redelivers when its
  current lease ends).
- **Flow control.**  Outstanding = buffered + handed out and not settled
  (including settles and releases not yet confirmed by Pub/Sub).
  No pull is issued while `max_outstanding_messages` or
  `max_outstanding_bytes` is reached (Pub/Sub keeps the messages), and
  `maxMessages` is capped by the free message capacity.  Bytes are only
  checked before a pull, so one batch may overshoot the byte limit.  The
  pull response body itself is read incrementally under a cap of the free
  byte allowance + 16 MiB (one maximal message, base64) + 16 KiB per
  requested message (at most 1.5 GiB), before any JSON parsing; a larger
  body is rejected as a redacted `invalid_response` (nothing buffered or
  acked; the messages redeliver after the ack deadline) and the next pull
  asks for half as many messages (doubling back after successful pulls).
- **Fairness and bounds.**  The driver's event loop is unbiased: a
  sustained stream of `ack` calls cannot starve the pull, settles or lease
  completions.  Wake-ups (`pause`, `resume`, capacity freed) are coalesced
  into a single pending notification instead of being queued, and
  `shutdown` is a separate signal the driver checks before every event, so
  it never waits behind a settle backlog.
- **Leases.**  A received message is assumed to be leased for only 10 s (the
  minimum; the subscription's real deadline is unknown) until the receipt
  `modifyAckDeadline(min(lease_extension, max_lease - settle_timeout - 1 s))`
  succeeds.  It is extended again once `lease_refresh_ratio` of the current
  lease has elapsed (default: 30 s into a 60 s lease), with
  `min(lease_extension, time left to max_lease - settle_timeout - 1 s)`
  rounded **down** to whole seconds.  Reserving `settle_timeout` plus the
  driver's 1 s transport backstop means no request ever sets a deadline
  past `max_lease`, even if Pub/Sub applies it as late as its success is
  still accepted: once the deadline reaches `max_lease - settle_timeout -
  1 s`, no further extension is sent (with `max_lease ≤ settle_timeout +
  1 s` not even the receipt modAck).  The seconds are re-capped right
  before each request is sent, so time between scheduling and sending
  never adds to that.  Since Pub/Sub sets the
  deadline somewhere between sending and answering, a confirmed lease is
  assumed to end at the earliest `sent + seconds` (delivery, refresh,
  lapse) and at the latest `answered + seconds` (how long a failing release
  keeps the message outstanding).  At `max_lease` the handle stops
  extending: a buffered message is evicted and nacked (after any in-flight
  request for it completes), a handed-out one is dropped from lease
  management (a later ack is still forwarded).  If a lease lapses —
  extensions keep failing, or its last extension ran up to `max_lease -
  settle_timeout - 1 s` — a buffered message is evicted without a nack (Pub/Sub
  redelivers it by `max_lease`).  Failed extensions are retried after 1 s.
- **Errors** are classified from the HTTP status or transport failure, never
  from server text:

  | class | cases | effect |
  |---|---|---|
  | transient | 408, 409, 429, 499, 5xx, connect / DNS / TLS errors, body or decode errors, invalid pull bodies (a top level that is not a JSON object, a `receivedMessages` that is present but not an array, more messages than the requested `maxMessages`, implausible ids, missing `ackId`: the whole batch is rejected, nothing is buffered; an absent or `null` `receivedMessages` is an empty pull), ADC credential fetch failures | backoff `backoff_initial` doubling to `backoff_max`, jitter ×U[0.5, 1.0]; health `Backoff{attempt, retry_in_ms}`; `reconnects` counts recoveries |
  | timeout | the client `pull_timeout` elapsed | pull again at once, no backoff; leases granted to a lost response redeliver after the ack deadline |
  | permanent | 400, 403, 404, other 4xx; 401 with a literal token; a second consecutive 401 with ADC (the first is retried so the token can refresh; any other pull outcome in between — success, timeout, transient or invalid response — resets the count) | stop pulling, health `Failed{reason}`; `poll` returns the already-buffered messages first, then the error; settles and lease extensions continue.  Build a new source to recover. |

- **Pause / resume.**  `pause` stops new pulls (an in-flight pull completes
  and is buffered); `poll` keeps draining and leases keep being extended,
  so a pause up to `max_lease` loses nothing.  Both are idempotent and no-ops
  after shutdown or failure.
- **Empty pulls** are normal and re-pulled at once, at most one every 100 ms
  (guards against a proxy or emulator that answers a long-poll instantly).

### `PersistentConfig`

Deserializes with defaults for missing fields; durations are integer
milliseconds.  Out-of-range values are clamped (and the clamped field names
logged) when the source is built.

| field | default | range | meaning |
|---|---|---|---|
| `max_outstanding_messages` | 100 | 1 – 10000 | buffered + handed-out-unsettled messages |
| `max_outstanding_bytes` | 64 MiB | 1 MiB – 1 GiB | same, in bytes (approximate; may overshoot by one batch) |
| `max_messages_per_pull` | 100 | 1 – 1000 | `maxMessages`, also capped by free capacity |
| `pull_timeout` | 60000 | 10 s – 600 s | client deadline of one long-pull |
| `lease_extension` | 60000 | 10 s – 600 s | lease set on receipt and by every extension, capped by what is left of `max_lease` minus `settle_timeout` and 1 s |
| `lease_refresh_ratio` | 0.5 | 0.25 – 0.9 | extend once this fraction of the lease has elapsed |
| `max_lease` | 600000 | 10 s – 3600 s | total lease per message from receipt |
| `receipt_modack` | true | | `modifyAckDeadline(min(lease_extension, max_lease - settle_timeout - 1 s))` right after each pull (none when that is 0); a `manual` / `none` hand-out of an extended message is then reset to 10 s |
| `backoff_initial` | 500 | 10 ms – 60 s | first reconnect delay |
| `backoff_max` | 30000 | `backoff_initial` – 600 s | largest reconnect delay |
| `settle_timeout` | 10000 | 1 s – 60 s | client deadline of one `acknowledge` / `modifyAckDeadline` |

### Shutdown and drop

`shutdown(mode, within)` never takes longer than `within` (plus scheduling
noise).  It stops pulling, waits for an in-flight pull for at most half of
`within` (what it returns is released with the buffer), flushes queued
settles, then releases every buffered message with `modifyAckDeadline 0`.

- `NackBuffered` (default): handed-out unsettled messages are no longer
  extended; they redeliver when their current lease ends.
- `Drain`: additionally keeps extending handed-out messages and waits for
  them to be settled through `ack()` until `within` elapses.

`within = 0` skips every step.  `within` is clamped to one year, so
`Duration::MAX` is accepted (no overflow, no panic).  The `ShutdownReport`
has `acks_flushed` and `settle_errors` (settles through the driver and
direct settles — callers after the channel closed, or handed back at
teardown — confirmed or failed before the report is published, counted
under the same lock that publishes it; later ones appear only in the
stats), `nacked_buffered`, `nack_errors` (including buffered
messages whose release may be overtaken by an extension with an unknown
outcome), `unsettled_released`, `left_to_direct_settles`, `releases_unconfirmed`
(`max_lease` nacks and `manual` / `none` resets given up during shutdown or
still unconfirmed when the driver stopped — including a reset whose message
was being acked or nacked through `ack()` at that point; they redeliver
when the lease Pub/Sub holds ends; those still unconfirmed when the driver
stopped are also counted in `unsettled_released`), `timed_out` (`within` elapsed before every step
finished) and `repeat`.  Failed source releases are retried during the
flush until confirmed or `within` elapses.  When `within` runs out, every
lease request still in flight is abandoned (its ids fenced, see *Unknown
outcomes*) and the driver's per-id state is dropped, so a retained handle
holds no lease and no driver-owned request bookkeeping.  Direct callers'
per-id tickets (nacks sent straight to Pub/Sub once the channel closed, or
handed back at teardown) are kept until their own bounded calls resolve,
so a later nack of the same id still waits for them.  A direct ack or nack
that starts while a `NackBuffered` shutdown is still flushing is
registered like a queued settle — only for its ids outstanding on this
handle; ids from another handle are sent and counted but neither
registered nor waited for: once it is confirmed, the buffered
message leaves the buffer and the shutdown's release does not nack it
again (a direct delayed nack is not cancelled by a later
`modifyAckDeadline 0`).  Before releasing the buffer, the shutdown closes
that registration and waits (within `within`) for the direct settles
already registered, so a failed direct ack restores its message in time
to be released with the rest.  A buffered message whose settle is still
pending at the release is left to that settle and counted in
`left_to_direct_settles`: a direct settle registered after registration
closed or unresolved when `within` ran out, or an ack / nack the driver
accepted and was still sending at the deadline.  The latter is handed
back to its caller together with its pending registration, and the
caller re-sends it directly.  Any settle the driver hands back is re-sent
only for the ids it had not resolved: ids of chunks of a multi-chunk
settle already confirmed (or failed, reported as the caller's error) are
not sent or counted again.  Only messages with such an explicit, live
owner are handed off.  Each keeps its lease past teardown until its
settle resolves: a confirmed ack settles it; a failed ack, or a caller
cancelled at any point (including a future dropped on a thread outside
the runtime), releases it (`modifyAckDeadline 0`) in the background on
the source's runtime.  The release is a bounded attempt
(`settle_timeout`), not a guarantee: if it fails, or cannot run because
the runtime has shut down, it is counted in `releases_unconfirmed` in the
stats and the message redelivers when its current lease ends.

Concurrent and repeated calls are safe, including cancelled ones.  The
first call atomically chooses the mode and the deadline and hands them to
the driver; the driver runs the sequence once and publishes the report into
shared state itself, so aborting or dropping the first caller's future
after that point loses nothing.  Every call returns that report; all but
the first have `repeat: true`, and no second release round runs.  A call
never waits past its own `within`: a later call whose `within` ends before
the report is ready returns `timed_out: true` with zero counts and
`repeat: true`.  After shutdown, `poll` returns an empty batch at once,
`ack` calls Pub/Sub directly (per-id ordering, fences and statistics as
above) and `health()` is `ShutDown`.

Dropping the handle without `shutdown` makes the driver release its buffer in
the background within 2 s (with a warning).  If the runtime itself is
shutting down, the task is cancelled and the leases simply expire:
at-least-once still holds.  A driver task that ends unexpectedly (cancelled
with its runtime, or a panic) still drops its buffered messages and its
leases locally — only messages handed off to a live pending settle are
kept — so a handle retained elsewhere holds no payloads: its
`buffered_messages` returns to zero at once, while `outstanding_messages` /
`outstanding_bytes` can stay nonzero until those live hand-offs resolve.

### `stats()` and `health()`

`stats()` is a cheap snapshot.  Counters since build: `pulls`,
`empty_pulls`, `pull_timeouts`, `transient_errors`, `reconnects`,
`received`, `delivered`, `acked`, `nacked`, `settle_errors` (failed settle
requests and failed source releases), `unknown_settles` (settled ids not
outstanding on the handle) — these four also count settles made directly
after shutdown — `redeliveries` (a `messageId` seen again within the last
4096 ids; approximate), `lease_extensions` (ids whose lease was set by a
successful `modifyAckDeadline`), `lease_extension_errors`,
`lease_expirations`, `buffer_evictions`, `invalid_responses`,
`fenced_nacks` (nacks reported as failed because an earlier positive
`modifyAckDeadline` of the id may still apply), `releases_unconfirmed` (source releases given up
without confirmation).  Gauges:
`outstanding_messages`, `outstanding_bytes`, `buffered_messages`,
`oldest_unsettled_age_ms`, `paused`.

`health()` is `Starting`, `Connected`, `Paused`, `Backoff{attempt,
retry_in_ms}`, `Failed{reason}` or `ShutDown`.

**Redaction.**  The `Failed` reason, every `ack_error` and every error
returned by `poll` / `ack` reuse the bounded source's redaction: a canonical
`google.rpc.Code` name and numeric code at most, transport errors without
the URL, ADC failures as a fixed category.  No token, URL, resource path or
server `message` / `details` can reach health, stats, logs or errors.  Log
lines carry only static labels and counts.

### Ordering keys and exactly-once delivery

- The buffer is FIFO in receive order and `poll` preserves it (it never
  hands out a message ahead of an older buffered one, see `poll` above), so a single
  sequential consumer sees Pub/Sub's per-key order.  There is **no per-key
  serialization of dispatch**: concurrent dispatch, a nack or a lease expiry
  can reorder processing (Pub/Sub then redelivers the key's later messages
  too; the worker's dedup absorbs duplicates).  `orderingKey` is not added
  to `metadata`, so the output stays identical to the bounded drain.
- Subscriptions with **exactly-once delivery** are not supported yet: acks
  are not parsed per id.

## Tests

- `cargo test --lib subscription` and `cargo test --lib pubsub` run the
  config validation tests and the `wiremock` local-server tests.  These check
  request paths, base64 bodies, attributes, `orderingKey`, publish limits,
  emulator no-auth precedence, bearer header selection, and error
  redaction (including hostile response bodies).  For the persistent
  source's REST transport they also check the long-pull body (no
  `returnImmediately`), that its messages are identical to the bounded
  drain's, ack / modAck bodies and 512 KB chunking, status → error class,
  timeouts, hostile, malformed (non-object, non-array `receivedMessages`)
  and oversized (more than `maxMessages`) pull bodies, an end-to-end
  `build_persistent_source` run (receive → defer poll → ack → shutdown
  release), and the `manual` reset on the wire (receipt
  `modifyAckDeadline(60)`, then exactly one `modifyAckDeadline(10)`).
- `cargo test --lib persistent` runs the persistent source's driver tests
  against a scripted fake transport with paused Tokio time (no network):
  poll waits and wakeups, a pull slower than the poll window, flow control,
  receipt modAck and periodic extension, `max_lease` (including
  `max_lease < lease_extension`), lapsed leases, every ack mode (including
  the `manual` / `none` reset), settle batching and chunking, nack
  validation, settles counted as outstanding until confirmed and the
  failure policy, backoff with jitter, permanent errors (including the ADC
  401 retry and its reset on any other outcome), pull timeouts, empty-pull
  spacing, pause / resume, every shutdown mode, concurrent shutdowns with
  different modes, an aborted first shutdown caller, `Duration::MAX`, drop,
  and the redelivery metric.  A fake transport that delays
  `modifyAckDeadline` responses proves a nack (user, `max_lease`, or a
  direct call after shutdown) is never overtaken by an in-flight extension
  or delayed nack, that late successes never hold a message past
  `max_lease`, and that fences are pruned on time and capped; a driverless
  handle proves `poll` never hands out a lease at its expiry boundary.
  Bounded settle backpressure, coalesced wake-ups, shutdown behind a settle
  backlog, restoration after failed settles and post-shutdown statistics
  are covered too.  They also run with `--no-default-features`.
- `PUBSUB_EMULATOR_HOST=localhost:8085 cargo test --lib pubsub_emulator`
  additionally runs the live emulator tests.  One drains a message
  (`pubsub_emulator_bounded_drain`).  The other runs publish → poll
  (`ack: defer`) → extend → ack through the tool
  (`pubsub_emulator_publish_extend_ack`).  A third runs the persistent
  source: publish → persistent poll → ack → shutdown, after which a bounded
  poll must see the released message (`pubsub_emulator_persistent_roundtrip`).
  All skip when the variable is unset.  The publish test deletes its topic and subscription from a drop
  guard, so cleanup is attempted even when an assertion fails.  To start an emulator:
  `gcloud beta emulators pubsub start --host-port=localhost:8085`, or the
  `gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators` image.

### Real Pub/Sub (credential-gated)

`tests/pubsub_real.rs` has two tests against the **real** Pub/Sub API
(noetl/tools#143).  `real_pubsub_publish_poll_extend_ack` runs the bounded
flow through the public tool API only (below);
`real_pubsub_persistent_receive_ack_shutdown` covers the persistent source
(see "Persistent source test" further down).  Both use the same variables and
subscription and take a process-wide lock, so they never run at the same
time; pass `--test-threads=1` as well.

Every message carries a per-run marker attribute (`noetl_test_run`) and a
sequence number (`noetl_test_seq`).  All polls use `ack: defer` and
`batch: 10`.

1. **Floor probe** (noetl/tools#57).  A `poll` with `timeout_ms: 1000` runs
   concurrently with a `publish` of one marker message issued 2 s after the
   poll starts, and that same poll must return the marker.  Without the
   5000 ms real-Pub/Sub floor the poll would give up after about 1.5 s,
   before the message exists.  The probe is retried up to 3 times, because
   the poll can return early with foreign messages, or real Pub/Sub can skip
   a fresh message on one pull.  If the poll has already returned when the
   2 s delay is up, that attempt's probe is not published at all.  Before
   each retry, the test drains every probe message published by an earlier
   attempt and not yet delivered.  It polls (`timeout_ms: 5000`) until they
   arrive, extending them as it goes, so a stale probe cannot satisfy or
   disturb the next attempt.  If one of them misses its delivery deadline,
   the test fails with a delivery error, not a floor error.  If no attempt
   returns its own marker, the test fails.  The message counts how many
   probe polls ended empty before the publish (which points at the floor)
   and how many ended with other messages (which points at a shared
   subscription).  Probe messages are this run's own messages: they must
   be delivered and are extended and acked like the others.
2. `publish` a batch of 3 messages.
3. `poll` (`timeout_ms: 5000`) until every own message (the 3, plus any
   probe message not yet seen) has arrived.  Every poll must finish within
   the 6 s whole-poll bound plus a slack.  Each message must arrive within
   the delivery deadline counted from its own publish; each poll is cut off
   at the time left before the earliest missing message's deadline.
   Several pulls are allowed, because real Pub/Sub does not always return a
   fresh message on the first pull.  After every poll the test `extend`s all
   live own handles to 20 s, so no lease can lapse between delivery and the
   final extend.  Every poll result must have `acked: false`,
   `ack_mode: "defer"`, and each own message's `ack_id` must appear in the
   top-level `ack_ids`.
4. **Extend and hold.**  A final `extend` sets every own lease to 20 s.  The
   test then keeps polling (`timeout_ms: 1000`) for 13 s, counted from when
   that `extend` call returned.  That is past the subscription's 10 s ack
   deadline but before the 20 s extended expiry: the last poll starts before
   13 s and ends within the 6 s whole-poll bound.  The test fails if any own
   message comes back: either `modifyAckDeadline` did not take effect, or
   Pub/Sub sent a rare at-least-once early duplicate (rerun once to tell
   which).  The same polls re-check the floor: at least one
   poll that returned no messages at all must have lasted 2 s or more.  If
   every hold poll returned foreign messages, this check is skipped with a
   printed note.
5. `ack` every own handle seen (stale duplicates included).
6. **Redelivery watch** (default 40 s, at least 40 s: the rest of the 20 s
   lease plus two 10 s ack deadlines).  Pub/Sub is at-least-once, so one
   redelivery of an acked message is tolerated: the test prints a note and
   acks it again.  The test fails only if the same message comes back a
   second time after that re-ack, which means the ack is not effective.

Only messages with this run's marker are extended or acked.  Any other
message on the subscription is left alone: the defer poll leases it and the
lease simply expires.  The test never purges or seeks the subscription.  A
drop guard carries the run marker.  It acks this run's outstanding handles,
and when the test fails it also runs a bounded cleanup drain (up to about 30 s of
`timeout_ms: 1000`, `ack: defer` polls) that acks only messages carrying
this run's marker, including ones that were leased but not yet seen.  The
guard acks every handle it has seen first.  If acking the outstanding
handles fails, those messages stay until retention drops them (10 minutes
in the setup below).  Unseen own messages that the drain does not reach in
its ~20 s also stay until retention drops them.  A later run treats leftover
messages as foreign.

Both tests are `#[ignore]`d.  With `--ignored` each prints a skip note and passes
when **none** of the three required variables is set; the timing variables
are then not read, so a malformed one does not matter.  It panics, rather
than skipping, when only some of the three are set.  When all three are
set, it also panics if `PUBSUB_EMULATOR_HOST` is set (non-blank), or if a
timing variable is not a whole number, is below its minimum or is above
its maximum (600000 ms for each).

| variable | meaning |
|---|---|
| `NOETL_TOOLS_REAL_PUBSUB_PROJECT` | required: GCP project id |
| `NOETL_TOOLS_REAL_PUBSUB_TOPIC` | required: topic, short name or `projects/<p>/topics/<t>` |
| `NOETL_TOOLS_REAL_PUBSUB_SUBSCRIPTION` | required: subscription attached to that topic and **dedicated to the test** (10 s ack deadline, exactly-once delivery off), short name or `projects/<p>/subscriptions/<s>` |
| `NOETL_TOOLS_REAL_PUBSUB_TOKEN` | optional bearer token, used instead of ADC (passed through the `auth` alias; never printed) |
| `NOETL_TOOLS_REAL_PUBSUB_LATENCY_SLACK_MS` | optional slack added to the 6 s per-poll bound (default 4000, range 500 to 600000) |
| `NOETL_TOOLS_REAL_PUBSUB_DEADLINE_MS` | optional per-message delivery deadline, counted from its publish (default 60000, range 15000 to 600000) |
| `NOETL_TOOLS_REAL_PUBSUB_REDELIVERY_WINDOW_MS` | optional time spent watching for redeliveries after the ack (default 40000, range 40000 to 600000; values outside it are rejected) |

Without a token the tool uses Application Default Credentials:
`GOOGLE_APPLICATION_CREDENTIALS` pointing at a service-account key, or
`gcloud auth application-default login`.  The test never sets `endpoint`, and
it refuses to run when `PUBSUB_EMULATOR_HOST` is set, so it cannot quietly
hit an emulator instead.

IAM for the identity that runs it:

- `roles/pubsub.publisher` on the topic,
- `roles/pubsub.subscriber` on the subscription.

No viewer or admin role is needed: the test does not read or change topic or
subscription metadata.

A throwaway topic and subscription.  The ack deadline must be **10 s**: the
hold in step 4 is timed against it.  Leave exactly-once delivery **off**
(the default; do not pass `--enable-exactly-once-delivery`): the test acks
stale duplicate handles too, and it relies on at-least-once semantics for
the redelivery check.

```sh
PROJECT=my-project
# Placeholder: the email of the service account that runs the test.
SA_EMAIL=noetl-tests@"$PROJECT".iam.gserviceaccount.com
gcloud pubsub topics create noetl-tools-real-test --project="$PROJECT"
gcloud pubsub subscriptions create noetl-tools-real-test-sub \
  --project="$PROJECT" --topic=noetl-tools-real-test \
  --ack-deadline=10 --message-retention-duration=10m --expiration-period=1d
# Only when the runner is not the project owner/editor:
gcloud pubsub topics add-iam-policy-binding noetl-tools-real-test --project="$PROJECT" \
  --member="serviceAccount:$SA_EMAIL" --role=roles/pubsub.publisher
gcloud pubsub subscriptions add-iam-policy-binding noetl-tools-real-test-sub --project="$PROJECT" \
  --member="serviceAccount:$SA_EMAIL" --role=roles/pubsub.subscriber
```

When the test runs as a user account (`gcloud auth application-default
login`), use `--member="user:you@example.com"` instead.

Run it:

```sh
NOETL_TOOLS_REAL_PUBSUB_PROJECT="$PROJECT" \
NOETL_TOOLS_REAL_PUBSUB_TOPIC=noetl-tools-real-test \
NOETL_TOOLS_REAL_PUBSUB_SUBSCRIPTION=noetl-tools-real-test-sub \
  cargo test --locked --test pubsub_real -- --ignored --nocapture --test-threads=1
```

The bounded test takes about 1 to 1.5 minutes, longer if the probe or
delivery retries: the floor probe, delivery, the 13 s hold and the 40 s
redelivery watch, with polls of up to 6 s each.  The persistent test takes
about 1.5 minutes: delivery, the 25 s hold, the 40 s redelivery watch and
the shutdown check.

#### Persistent source test

`real_pubsub_persistent_receive_ack_shutdown` builds a handle with
`build_persistent_source` (real endpoint, ADC or the token alias;
`max_outstanding_messages: 20`, `lease_extension: 20 s`, `max_lease: 120 s`)
and checks, with the same markers and drop guard as the bounded test:

1. **Receive latency.**  Publish 3 messages and drain with `poll`
   (`timeout_ms: 1000`, `ack: defer`).  Every poll must return within
   `1 s + 1 s + NOETL_TOOLS_REAL_PUBSUB_LATENCY_SLACK_MS`, and every message
   must arrive within the delivery deadline of its publish.
2. **Automatic lease extension.**  Hold the handed-out messages for 25 s
   (past the 10 s ack deadline and past one 20 s lease) with no manual
   `extend`, polling meanwhile: no own message may come back, and
   `stats().lease_extensions` must grow with no extension errors.
3. **Ack without redelivery.**  `ack` the 3 handles through the handle
   (`disposed == 3`), then watch the redelivery window through the same
   handle (one at-least-once redelivery is tolerated and re-acked, as in the
   bounded test).
4. **Shutdown release.**  Publish 2 more, wait (no polling) until
   `stats().buffered_messages >= 2`, then `shutdown(NackBuffered, 10 s)`:
   `nacked_buffered >= 2`, `nack_errors == 0`, not timed out, and a second
   call reports `repeat`.  A bounded tool poll must then see both within
   15 s, well before their 20 s extended lease would have lapsed, which
   proves the `modifyAckDeadline 0` took effect; they are acked through the
   tool.
5. `health()` was `Connected` during the run and is `ShutDown` at the end.

Foreign messages it hands out are never acked or nacked: the handle extends
them until `max_lease` (120 s) and then leaves them to expire, so on a
shared subscription they are delayed up to about two minutes.  If the test
fails, a guard shuts the handle down (releasing its buffer) and the
bounded test's cleanup drain acks this run's own messages.

It never calls GCP in CI, for two independent reasons: the test is
`#[ignore]`d and CI never passes `--ignored` (a plain `cargo test` only
lists it as ignored), and CI does not set the `NOETL_TOOLS_REAL_PUBSUB_*`
variables, so even an `--ignored` run there skips with a note.  Delete the
resources afterwards with `gcloud pubsub subscriptions delete ...` and
`gcloud pubsub topics delete ...` (or let `--expiration-period` remove an
idle subscription).

Cost and side effects: each run of the bounded test publishes 4 to 6 small
messages (the persistent test 5) and makes a
few dozen pull / modifyAckDeadline / acknowledge calls, which is far inside
the Pub/Sub free tier.  Because the defer polls lease whatever is on the
subscription, use a subscription that nothing else consumes: other messages
are not lost, but they are held back before they are redelivered to their
real consumer.  The bounded test holds a foreign message for one ack
deadline (it never extends it); the persistent test's handle extends every
message it leases, so a foreign message it hands out is held until its
120 s `max_lease`, and one still buffered at shutdown is released at once
(see "Persistent source test" above).

**Runs that share a subscription must be serialized.**  Concurrent runs do
not ack each other's messages (each run has its own marker), but each run's
`defer` polls lease the other run's messages as foreign and hold them for an
ack deadline (the persistent test: up to its 120 s `max_lease`), which can push them past the other run's delivery deadline,
make its floor probe miss, or make its redelivery checks see late messages.
Give every concurrent run (for example each CI shard or developer) its own
dedicated subscription.

Troubleshooting:

- Each tool call fetches a fresh ADC token, and for `poll` that happens
  inside the pull window (the 5.5 s pull budget covers credential lookup and
  the pull).  A slow ADC source (a cold metadata server, a slow token
  endpoint) can therefore eat into the window: a poll can come back empty or
  over its bound, or the floor probe can miss its marker.  Rerun, raise
  `NOETL_TOOLS_REAL_PUBSUB_LATENCY_SLACK_MS`, or pass a pre-fetched token in
  `NOETL_TOOLS_REAL_PUBSUB_TOKEN` (for example
  `$(gcloud auth print-access-token)`).
- "came back ... after their lease was extended": check the subscription's
  ack deadline is 10 s and nothing else consumes it.
- "redelivered again after being re-acked": check exactly-once delivery is
  off and that no other run uses the same subscription.
