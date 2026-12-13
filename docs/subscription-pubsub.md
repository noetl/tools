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
otherwise be dropped, publishing a different message).  Every other unknown key is ignored, as for every other operation:
step-envelope keys the worker injects (`args`, `sink`, `kind`, `name`, ...)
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

## Tests

- `cargo test --lib subscription` and `cargo test --lib pubsub` run the
  config validation tests and the `wiremock` local-server tests.  These check
  request paths, base64 bodies, attributes, `orderingKey`, publish limits,
  emulator no-auth precedence, bearer header selection, and error
  redaction (including hostile response bodies).
- `PUBSUB_EMULATOR_HOST=localhost:8085 cargo test --lib pubsub_emulator`
  additionally runs the live emulator tests.  One drains a message
  (`pubsub_emulator_bounded_drain`).  The other runs publish → poll
  (`ack: defer`) → extend → ack through the tool
  (`pubsub_emulator_publish_extend_ack`).  Both skip when the variable is
  unset.  The publish test deletes its topic and subscription from a drop
  guard, so cleanup is attempted even when an assertion fails.  To start an emulator:
  `gcloud beta emulators pubsub start --host-port=localhost:8085`, or the
  `gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators` image.
