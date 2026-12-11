# Tool subprocess environment

The `shell`, `python` and `agent` (`framework: claude-code`) tools run child
processes.  Since noetl/noetl#84 (finding F6) those children no longer inherit
the worker's full environment: the *implicitly inherited* environment is
filtered so that worker credentials are not handed to playbook code
(`printenv`, `os.environ`, ...).  Implementation: `src/subprocess_env.rs`.

**Limitation — this filters inheritance only; it is not an isolation
boundary.**  A child running as the same UID as the worker can still read the
worker's original environment via `/proc/<ppid>/environ` (Linux) or
`ps eww <ppid>` (macOS), and can read secret files such as the target of
`NOETL_INTERNAL_API_TOKEN_FILE`.  Mitigations are worker-side —
`prctl(PR_SET_DUMPABLE, 0)`, running tool children under a separate UID, and
restrictive permissions on secret files — and are out of scope for this
change.

The child environment is built in this order:

1. start empty (`env_clear()`);
2. add the worker environment, filtered as described below;
3. tool-specific adjustments — the claude-code agent additionally removes
   `ANTHROPIC_API_KEY` / `ANTHROPIC_AUTH_TOKEN` (unchanged behaviour);
4. the step's own `env:` entries, **last**.

Step `env:` is explicit playbook intent, so it always works as before and may
set any name, including one on the hard-deny list.  The filter only governs
what is inherited *implicitly* from the worker.

## `NOETL_SUBPROCESS_ENV_MODE`

| Value | Behaviour |
|-------|-----------|
| unset / empty / `inherit-minus-deny` / `inherit_minus_deny` (trimmed, case-insensitive) | **Default.** Inherit the worker environment minus the hard-deny list. Non-breaking for existing playbooks **except for hard-denied names** (see below). |
| `allowlist` | Inherit only the baseline allowlist plus `NOETL_SUBPROCESS_ENV_PASSTHROUGH`, then remove the hard-deny list. |
| anything else | A warning is logged (once per process) and the filter **fails closed** to `allowlist` (on every spawn). |

**Breaking change for hard-denied names, even in the default mode.**  A
`shell` or `python` step that read a hard-denied name directly from the
inherited environment now sees it unset.  This includes every name listed in
`NOETL_KEYCHAIN_ENV_VARS` — e.g. `NOETL_FLIGHT_BEARER_TOKEN`, which a step
could previously read as `$NOETL_FLIGHT_BEARER_TOKEN` from the pod
environment.  A step that legitimately needs such a value must receive it
through an explicit step `env:` entry filled via the keychain/secret template
path, not through inheritance.

Baseline allowlist: `PATH`, `HOME`, `USER`, `LOGNAME`, `SHELL`, `TERM`,
`LANG`, `LC_*`, `TZ`, `TMPDIR`, `TMP`, `TEMP`, `PWD`, `XDG_*`,
`SSL_CERT_FILE`, `SSL_CERT_DIR`, `REQUESTS_CA_BUNDLE`, `CURL_CA_BUNDLE`,
`HTTP_PROXY`, `HTTPS_PROXY`, `NO_PROXY`, `ALL_PROXY` (and lowercase
`http_proxy`, `https_proxy`, `no_proxy`, `all_proxy`), and on Windows
`SYSTEMROOT`, `COMSPEC`, `PATHEXT`, `WINDIR`, `USERPROFILE`, `APPDATA`,
`LOCALAPPDATA`, `PROGRAMDATA`, `SYSTEMDRIVE`, `PROGRAMFILES`, `USERNAME`,
`HOMEDRIVE`, `HOMEPATH`, `NUMBER_OF_PROCESSORS`.  `VIRTUAL_ENV`, cloud
credentials and everything else must be listed in the passthrough if a step
needs them.  Common passthrough candidates: `NODE_EXTRA_CA_CERTS` (claude-code
is a Node app and ignores `SSL_CERT_FILE`), `CLAUDE_CONFIG_DIR`,
`CLAUDE_CODE_OAUTH_TOKEN` (the usual claude-code subscription login on a
headless pod; without it a pod-based login fails in `allowlist` mode), and
`LD_LIBRARY_PATH` (Pythons installed outside standard locations).

The claude-code agent step has no `env:` block, so a name listed in
`NOETL_KEYCHAIN_ENV_VARS` (or any other hard-denied name) can **never** reach
claude-code or the MCP servers it launches — passthrough cannot re-admit it.
Do not list a variable that claude-code needs (such as
`CLAUDE_CODE_OAUTH_TOKEN`) in `NOETL_KEYCHAIN_ENV_VARS`.

## `NOETL_SUBPROCESS_ENV_PASSTHROUGH`

Comma- and/or whitespace-separated list of extra variable names admitted in
`allowlist` mode (e.g. `GOOGLE_APPLICATION_CREDENTIALS, VIRTUAL_ENV`).  Empty
entries are ignored.  It has no effect in the default mode and can never
re-admit a hard-denied name.

## Hard-deny list

Removed from the inherited environment in **every** mode; deny always wins
over the passthrough:

- names starting with `NOETL_INTERNAL_API_TOKEN` (covers `NOETL_INTERNAL_API_TOKEN_FILE`, ...)
- names starting with `NATS_`
- `NOETL_SERVER_URL`
- names starting with `NOETL_TLS_CLIENT_`
- `NOETL_KEYCHAIN_ENV_VARS`, and every name listed in its value
  (comma- and/or whitespace-separated)
- the control variables `NOETL_SUBPROCESS_ENV_MODE` and
  `NOETL_SUBPROCESS_ENV_PASSTHROUGH`

The list covers **worker credentials only**.  Other secret names that can
appear when tools run in a combined server+worker environment (local CLI
runs, all-in-one dev pods) — e.g. `NOETL_NATS_URL`, `NOETL_ENCRYPTION_KEY`,
`POSTGRES_PASSWORD` — are *not* hard-denied and are removed only in
`allowlist` mode.

`NOETL_SERVER_URL` is denied to reduce exposure, not to hide the server's
location: python steps still receive `ctx.server_url` on stdin.

The deny check is case-insensitive on all platforms (`nats_url` is denied
too).  Allowlist/passthrough admission is exact-case on Unix and
case-insensitive on Windows.

Note: `GOOGLE_APPLICATION_CREDENTIALS`, `AWS_*` and other cloud credentials
are *not* hard-denied — existing playbooks rely on them.  Use `allowlist` mode
to stop inheriting them.
