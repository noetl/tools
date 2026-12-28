//! Validation, auth, endpoint and planning tests.  Wire behaviour is covered
//! by `tests/object_store.rs`.
//!
//! Parsing, auth and endpoint rules are the same in every build, so these
//! tests bypass the "provider not compiled in" check and run with any
//! combination of the `gcs` and `s3` features.

use serde_json::{json, Value};

use super::config::{GetDest, PutSource};
use super::response::{timed_out, Call};
use super::*;
use crate::redact::Secret;

fn tool_config(config: Value) -> ToolConfig {
    ToolConfig {
        kind: OBJECT_STORE_KIND.into(),
        config,
        timeout: None,
        retry: None,
        auth: None,
    }
}

fn env_of(vars: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
    let vars: std::collections::HashMap<String, String> = vars
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    move |name| vars.get(name).cloned()
}

/// `base` with `extra` merged over it.
fn with(mut base: Value, extra: Value) -> Value {
    for (k, v) in extra.as_object().unwrap() {
        base[k] = v.clone();
    }
    base
}

fn ctx() -> ExecutionContext {
    ExecutionContext::new(7, "s", "http://noetl")
}

fn parsed(config: Value) -> Result<Parsed, String> {
    config::parse(&tool_config(config), &ctx()).map_err(|e| e.to_string())
}

fn plan_with(config: Value, vars: &[(&str, &str)]) -> Result<Plan, String> {
    plan(&tool_config(config), &ctx(), &env_of(vars)).map_err(|e| e.to_string())
}

/// [`super::plan`] for any provider, compiled in or not.
fn plan(
    config: &ToolConfig,
    ctx: &ExecutionContext,
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<Plan, ToolError> {
    plan_parsed(&config::parse(config, ctx)?, ctx, env)
}

/// [`super::credential_alias`] for any provider.
fn credential_alias(
    config: &ToolConfig,
    ctx: &ExecutionContext,
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<Option<String>, ToolError> {
    Ok(endpoint::needs_alias(&config::parse(config, ctx)?, env))
}

fn head(provider: &str) -> Value {
    json!({"provider": provider, "operation": "object_head", "bucket": "bkt", "key": "k"})
}

fn err<T>(r: Result<T, String>) -> String {
    match r {
        Ok(_) => panic!("expected an error"),
        Err(e) => e,
    }
}

// ---- config ----

#[test]
fn operations_have_canonical_names_only() {
    for op in Operation::ALL {
        assert_eq!(Operation::parse(op.as_str()).unwrap(), op);
        for key in op.required_keys() {
            assert!(op.accepts_key(key), "{key}");
        }
    }
    for alias in [
        "put",
        "get",
        "list",
        "put_object",
        "create_bucket",
        "Object_Put",
        "",
    ] {
        let e = Operation::parse(alias).unwrap_err().to_string();
        assert!(
            Operation::ALL.iter().all(|op| e.contains(op.as_str())),
            "{e}"
        );
    }
}

#[test]
fn every_tool_key_is_used_by_some_operation() {
    for key in TOOL_KEYS {
        assert!(Operation::ALL.iter().any(|op| op.accepts_key(key)), "{key}");
        assert!(!FRAMEWORK_KEYS.contains(key));
    }
}

#[test]
fn unknown_keys_are_named_without_their_value() {
    for (key, hint) in [
        ("bukcet", "'bukcet'"),
        ("object", "'key'"),
        ("source_path", "'file_path'"),
        ("output_path", "'file_path'"),
    ] {
        let e = err(parsed(with(head("gcs"), json!({key: "S3NTINEL"}))));
        assert!(e.contains(hint) && !e.contains("S3NTINEL"), "{e}");
    }
    let e = err(parsed(with(head("gcs"), json!({"tok S3NTINEL": 1}))));
    assert!(!e.contains("S3NTINEL"), "{e}");
    // Framework keys are accepted and not rendered.
    assert!(parsed(with(
        head("gcs"),
        json!({"kind": "object_store", "name": "n", "args": {"a": "{{ x | nofilter }}"},
               "input": {}, "retry": {}, "timeout": 5}),
    ))
    .is_ok());
}

#[test]
fn unused_and_wrong_provider_fields_are_errors_unless_blank() {
    for (provider, extra) in [
        ("gcs", json!({"region": "us-east-1"})),
        ("gcs", json!({"addressing": "path"})),
        ("s3", json!({"project": "p"})),
        ("gcs", json!({"content": "x"})),
        ("gcs", json!({"content": null})),
        ("gcs", json!({"exist_ok": true})),
        ("s3", json!({"file_path": "x"})),
        ("s3", json!({"metadata": {}})),
    ] {
        let name = extra.as_object().unwrap().keys().next().unwrap().clone();
        let e = err(parsed(with(head(provider), extra)));
        assert!(e.contains(&format!("'{name}' is not used")), "{e}");
    }
    for (provider, blank) in [("gcs", "region"), ("gcs", "addressing"), ("s3", "project")] {
        assert!(parsed(with(head(provider), json!({blank: " "}))).is_ok());
        assert!(parsed(with(head(provider), json!({blank: null}))).is_ok());
    }
}

#[test]
fn blank_targets_are_errors_and_blank_options_are_unset() {
    for key in [
        "bucket",
        "key",
        "endpoint",
        "auth",
        "provider",
        "operation",
        "anonymous",
    ] {
        for blank in [json!(""), json!("  "), json!(null), json!("{{ nope.x }}")] {
            let e = err(parsed(with(head("s3"), json!({key: blank}))));
            assert!(e.contains(&format!("'{key}'")), "{key}: {e}");
        }
    }
    let list = json!({"provider": "s3", "operation": "object_list", "bucket": "bkt",
                      "prefix": "", "delimiter": "", "page_token": "{{ nope }}",
                      "max_results": "", "region": ""});
    let Ok(Parsed {
        request: Request::ObjectList {
            delimiter, page, ..
        },
        region,
        ..
    }) = parsed(list)
    else {
        panic!()
    };
    assert!(delimiter.is_none() && page.prefix.is_none() && page.token.is_none());
    assert!(region.is_none());
    assert_eq!(page.max_results, 1000);

    let get = json!({"provider": "s3", "operation": "object_get", "bucket": "bkt", "key": "k",
                     "file_path": "{{ nope }}"});
    assert!(err(parsed(get)).contains("'file_path' is blank"));
}

#[test]
fn numbers_and_booleans_accept_text() {
    let list = |max: Value| {
        parsed(
            json!({"provider": "gcs", "operation": "bucket_list", "max_results": max,
                      "timeout_seconds": "20"}),
        )
    };
    for ok in [
        json!(100),
        json!("100"),
        json!("{{ 100 }}"),
        json!("1{{ 0 }}0"),
    ] {
        let p = list(ok).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(p.timeout_seconds, 20);
        let Request::BucketList { page } = p.request else {
            panic!()
        };
        assert_eq!(page.max_results, 100);
    }
    for bad in [
        json!(0),
        json!(1001),
        json!(1.5),
        json!("x"),
        json!(true),
        json!(-1),
    ] {
        assert!(err(list(bad)).contains("'max_results' must be an integer from 1 to 1000"));
    }
    let create = |exist_ok: Value| {
        parsed(
            json!({"provider": "s3", "operation": "bucket_create", "bucket": "bkt",
                      "exist_ok": exist_ok}),
        )
    };
    for (given, want) in [
        (json!("true"), true),
        (json!("False"), false),
        (json!(true), true),
        (json!(""), false),
    ] {
        let Request::BucketCreate { exist_ok, .. } = create(given).ok().unwrap().request else {
            panic!()
        };
        assert_eq!(exist_ok, want);
    }
    assert!(create(json!("yes")).is_err());
    assert!(create(json!(1)).is_err());
}

#[test]
fn bucket_and_key_rules() {
    for bad in ["ab", "Bkt", "-bkt", "bkt.", "b..t", "b/t", "bkt?x", "b%2ft"] {
        let e = err(parsed(with(head("s3"), json!({"bucket": bad}))));
        assert!(e.contains("'bucket' is invalid"), "{bad}: {e}");
    }
    for bad in [".", "..", "a/../b", "a/.", "a\nb", "a\0"] {
        let e = err(parsed(with(head("gcs"), json!({"key": bad}))));
        assert!(e.contains("'key'"), "{bad:?}: {e}");
    }
    assert!(err(parsed(with(head("gcs"), json!({"key": "k".repeat(1025)})))).contains("1024"));
    for good in [
        "a//b", "/a", "dir/", "...", "a/.b", " x ", "%2e%2e", "é🚀", "a+b",
    ] {
        let p = parsed(with(head("s3"), json!({"key": good}))).ok().unwrap();
        assert_eq!(p.request.key(), Some(good));
    }
    // A number is its text.
    let p = parsed(with(head("s3"), json!({"key": 7}))).ok().unwrap();
    assert_eq!(p.request.key(), Some("7"));
}

fn put(extra: Value) -> Result<(PutSource, String), String> {
    let base = json!({"provider": "gcs", "operation": "object_put", "bucket": "bkt", "key": "k"});
    match parsed(with(base, extra))?.request {
        Request::ObjectPut {
            source,
            content_type,
            ..
        } => Ok((source, content_type)),
        _ => unreachable!(),
    }
}

#[test]
fn put_payload_formats() {
    const TEXT: &str = "text/plain; charset=utf-8";
    for (extra, body, content_type) in [
        (json!({"content": "007"}), "007", TEXT),
        (json!({"content": ""}), "", TEXT),
        (json!({"content": " true\n"}), " true\n", TEXT),
        (
            json!({"content": {"a": [1, null]}}),
            r#"{"a":[1,null]}"#,
            "application/json",
        ),
        (json!({"content": 5}), "5", "application/json"),
        (
            json!({"content": "x", "content_format": "json"}),
            "\"x\"",
            "application/json",
        ),
        (
            json!({"content": null, "content_format": "json"}),
            "null",
            "application/json",
        ),
        (json!({"content": "x", "content_format": "text"}), "x", TEXT),
        (
            json!({"content": "aGVs\nbG8=", "content_format": "base64"}),
            "hello",
            "application/octet-stream",
        ),
        (
            json!({"content": "x", "content_type": "text/csv"}),
            "x",
            "text/csv",
        ),
    ] {
        let (source, got_type) = put(extra.clone()).unwrap_or_else(|e| panic!("{extra}: {e}"));
        let PutSource::Inline(bytes) = source else {
            panic!()
        };
        assert_eq!(
            (&bytes[..], got_type.as_str()),
            (body.as_bytes(), content_type)
        );
    }
    for (extra, want) in [
        (json!({}), "needs 'content' or 'file_path'"),
        (json!({"content": "x", "file_path": "f"}), "not both"),
        (json!({"content": null}), "content_format: json"),
        (
            json!({"content": 1, "content_format": "text"}),
            "must be a string",
        ),
        (
            json!({"content": "*", "content_format": "base64"}),
            "not valid base64",
        ),
        (
            json!({"content": "x", "content_format": "yaml"}),
            "'content_format' must be",
        ),
        (
            json!({"content": "xyz", "max_inline_bytes": 2}),
            "max_inline_bytes (2)",
        ),
        (
            json!({"content": "x", "max_inline_bytes": 104857601}),
            "104857600",
        ),
        (
            json!({"file_path": "f", "content_format": "text"}),
            "'content_format' cannot",
        ),
        (
            json!({"file_path": "f", "max_inline_bytes": 5}),
            "'max_inline_bytes' cannot",
        ),
        (
            json!({"content": "x", "content_type": "a\r\nb: c"}),
            "'content_type'",
        ),
    ] {
        let e = err(put(extra));
        assert!(e.contains(want), "{e}");
    }
    let (source, content_type) = put(json!({"file_path": "d/x.PARQUET"})).ok().unwrap();
    assert!(matches!(source, PutSource::File(p) if p == std::path::Path::new("d/x.PARQUET")));
    assert_eq!(content_type, "application/vnd.apache.parquet");
}

#[test]
fn metadata_rules() {
    let meta = |m: Value| {
        parsed(
            json!({"provider": "s3", "operation": "object_put", "bucket": "bkt", "key": "k",
                      "content": "x", "metadata": m}),
        )
        .map(|p| match p.request {
            Request::ObjectPut { metadata, .. } => metadata,
            _ => unreachable!(),
        })
    };
    let ok = meta(json!({"Source": "a b", "n": 7, "b": true, "z": "007"}))
        .ok()
        .unwrap();
    assert_eq!(
        json!(ok),
        json!({"source": "a b", "n": "7", "b": "true", "z": "007"})
    );
    assert!(meta(json!(null)).ok().unwrap().is_empty());
    for bad in [
        json!({"a b": "x"}),
        json!({"a": " x"}),
        json!({"a": "x  y"}),
        json!({"a": "é"}),
        json!({"a": "x\r\ny"}),
        json!({"a": ["x"]}),
        json!({"a": null}),
        json!({"A": "1", "a": "2"}),
        json!("x"),
    ] {
        assert!(meta(bad.clone()).is_err(), "{bad}");
    }
}

#[test]
fn s3_delete_cannot_promise_the_key_existed() {
    let delete = |provider: &str| {
        parsed(
            json!({"provider": provider, "operation": "object_delete", "bucket": "bkt",
                      "key": "k", "missing_ok": false}),
        )
    };
    assert!(delete("gcs").is_ok());
    assert!(err(delete("s3")).contains("S3 does not report"));
}

#[test]
fn timeouts_combine_and_conflicts_are_errors() {
    let timeout = |typed: Option<u64>, extra: Value| {
        let mut config = tool_config(with(head("gcs"), extra));
        config.timeout = typed;
        config::parse(&config, &ctx()).map(|p| p.timeout_seconds)
    };
    assert_eq!(timeout(None, json!({})).unwrap(), 300);
    assert_eq!(timeout(Some(9), json!({})).unwrap(), 9);
    assert_eq!(timeout(None, json!({"timeout": 8})).unwrap(), 8);
    assert_eq!(timeout(Some(9), json!({"timeout_seconds": 9})).unwrap(), 9);
    assert!(timeout(Some(9), json!({"timeout_seconds": 8})).is_err());
    assert!(timeout(None, json!({"timeout_seconds": 8, "timeout": 9})).is_err());
    assert!(timeout(Some(0), json!({})).is_err());
    assert!(timeout(None, json!({"timeout_seconds": 86401})).is_err());
}

#[test]
fn values_render_once_and_errors_echo_nothing() {
    let mut ctx = ctx();
    ctx.set_variable("tok", json!("a{{ other }}b"));
    ctx.set_variable("other", json!("S3NTINEL"));
    let config = |extra: Value| tool_config(with(head("gcs"), extra));
    let p = config::parse(&config(json!({"key": "{{ tok }}"})), &ctx)
        .ok()
        .unwrap();
    assert_eq!(p.request.key(), Some("a{{ other }}b"));
    for key in ["key", "auth"] {
        let e = config::parse(&config(json!({key: "{{ 'S3NTINEL' | nofilter }}"})), &ctx)
            .err()
            .unwrap();
        assert!(matches!(e, ToolError::Template(_)));
        let e = format!("{e} {e:?}");
        assert!(e.contains(key) && !e.contains("S3NTINEL"), "{e}");
    }
}

#[test]
fn typed_auth_is_refused() {
    let mut config = tool_config(head("gcs"));
    config.auth = Some(crate::registry::AuthConfig {
        auth_type: crate::registry::AuthType::Bearer,
        credential: None,
        token: Some("S3NTINEL".into()),
        username: None,
        password: None,
        header: None,
        scopes: None,
    });
    let e = config::parse(&config, &ctx()).err().unwrap();
    assert!(e.to_string().contains("ToolConfig.auth"));
    assert!(!format!("{config:?}{e:?}").contains("S3NTINEL"));
}

// ---- auth ----

fn auth_mode(provider: &str, auth: Value) -> Result<&'static str, String> {
    plan_with(with(head(provider), json!({"auth": auth})), &[]).map(|p| p.auth_mode)
}

fn google_key() -> Value {
    json!({"type": "service_account", "private_key": "S3NTINEL", "client_email": "a@b",
           "project_id": "key-project", "token_uri": "https://oauth2.googleapis.com/token"})
}

#[test]
fn literal_auth_modes() {
    let keys = json!({"access_key_id": "AK", "secret_access_key": "SK"});
    for (provider, auth, want) in [
        ("gcs", json!({"token": "t"}), "bearer"),
        (
            "gcs",
            json!({"access_token": "t", "mode": "bearer"}),
            "bearer",
        ),
        ("gcs", json!({"mode": "gcp_adc"}), "gcp_adc"),
        ("gcs", json!({"type": "none"}), "anonymous"),
        (
            "gcs",
            json!({"service_account_file": "/k.json"}),
            "service_account",
        ),
        (
            "gcs",
            json!({"service_account_json": google_key()}),
            "service_account",
        ),
        (
            "gcs",
            json!({"service_account_json": google_key().to_string()}),
            "service_account",
        ),
        ("gcs", google_key(), "service_account"),
        ("s3", keys.clone(), "static"),
        (
            "s3",
            with(keys, json!({"session_token": "x", "region": ""})),
            "static",
        ),
        (
            "s3",
            json!({"aws_access_key_id": "AK", "aws_secret_access_key": "SK", "type": "static"}),
            "static",
        ),
        ("s3", json!({"mode": "none"}), "anonymous"),
    ] {
        assert_eq!(auth_mode(provider, auth.clone()), Ok(want), "{auth}");
    }
    let env = [("AWS_ACCESS_KEY_ID", "AK"), ("AWS_SECRET_ACCESS_KEY", "SK")];
    for auth in [json!({"auth": {"mode": "env"}}), json!({})] {
        let p = plan_with(with(head("s3"), auth), &env).unwrap();
        assert_eq!(p.auth_mode, "env");
    }
    let p = plan_with(with(head("s3"), json!({"anonymous": true})), &env).unwrap();
    assert_eq!(p.auth_mode, "anonymous");
}

#[test]
fn bad_auth_maps_fail_without_echo() {
    for (provider, auth) in [
        ("gcs", json!({})),
        ("gcs", json!([])),
        ("gcs", json!(5)),
        ("gcs", json!({"token": ""})),
        ("gcs", json!({"token": null})),
        ("gcs", json!({"token": "{{ nope }}"})),
        (
            "gcs",
            json!({"token": "S3NTINEL", "access_token": "S3NTINEL"}),
        ),
        ("gcs", json!({"token": "S3NTINEL x"})),
        (
            "gcs",
            json!({"token": "S3NTINEL", "service_account_file": "S3NTINEL"}),
        ),
        ("gcs", json!({"token": "S3NTINEL", "tokne": "S3NTINEL"})),
        ("gcs", json!({"token": "S3NTINEL", "mode": "gcp_adc"})),
        ("gcs", json!({"mode": "none", "type": "none"})),
        ("gcs", json!({"mode": "S3NTINEL"})),
        ("gcs", json!({"mode": "bearer"})),
        ("gcs", json!({"project": "p"})),
        ("gcs", json!({"service_account_json": "S3NTINEL"})),
        (
            "gcs",
            json!({"service_account_json": {"type": "authorized_user"}}),
        ),
        (
            "gcs",
            json!({"service_account_json": google_key(), "service_account_file": "f"}),
        ),
        (
            "gcs",
            json!({"access_key_id": "S3NTINEL", "secret_access_key": "S3NTINEL"}),
        ),
        ("gcs", json!({"mode": "env"})),
        (
            "gcs",
            json!({"credential": "S3NTINEL", "token": "S3NTINEL"}),
        ),
        ("gcs", json!({"credential": ""})),
        ("gcs", json!({"mode": "none", "endpoint": ""})),
        ("s3", json!({"token": "S3NTINEL"})),
        ("s3", google_key()),
        ("s3", json!({"mode": "gcp_adc"})),
        ("s3", json!({"access_key_id": "S3NTINEL"})),
        ("s3", json!({"secret_access_key": "S3NTINEL"})),
        ("s3", json!({"session_token": "S3NTINEL"})),
        (
            "s3",
            json!({"access_key_id": "S3NTINEL", "secret_access_key": ""}),
        ),
        (
            "s3",
            json!({"access_key_id": "S3NTINEL/x", "secret_access_key": "S3NTINEL"}),
        ),
    ] {
        // Ambient credentials exist, and must not be used instead.
        let e = err(plan_with(
            with(head(provider), json!({"auth": auth})),
            &[("AWS_ACCESS_KEY_ID", "AK"), ("AWS_SECRET_ACCESS_KEY", "SK")],
        ));
        assert!(!e.contains("S3NTINEL"), "{auth}: {e}");
    }
    let e = err(parsed(with(
        head("gcs"),
        json!({"auth": "a", "anonymous": true}),
    )));
    assert!(e.contains("cannot be used with 'auth'"));
}

/// The resolved credentials for `auth`, with these secrets in the context.
fn credentials(
    provider: &str,
    auth: Value,
    secrets: &[(&str, &str)],
) -> Result<(Credentials, Option<String>), String> {
    let mut ctx = ctx();
    for (name, value) in secrets {
        ctx.set_secret(*name, *value);
    }
    let config = tool_config(with(head(provider), json!({"auth": auth})));
    let parsed = config::parse(&config, &ctx).map_err(|e| e.to_string())?;
    endpoint::resolve(&parsed, &ctx, &env_of(&[]))
        .map(|t| (t.credentials, t.project))
        .map_err(|e| e.to_string())
}

#[test]
fn literals_are_never_aliases_and_aliases_never_literals() {
    let secrets = [("tenant_b", "SECRET_B")];
    let bearer = |t: &str| Credentials::Bearer(Secret::new(t));
    let got = |auth: Value| credentials("gcs", auth, &secrets).map(|(c, _)| c);
    assert_eq!(got(json!({"token": "tenant_b"})), Ok(bearer("tenant_b")));
    assert_eq!(got(json!("tenant_b")), Ok(bearer("SECRET_B")));
    assert_eq!(
        got(json!({"credential": "tenant_b"})),
        Ok(bearer("SECRET_B"))
    );
    for missing in [json!("S3NTINEL"), json!("{\"token\": \"S3NTINEL\"}")] {
        let e = err(got(missing));
        assert!(
            e.contains("Authentication error") && !e.contains("S3NTINEL"),
            "{e}"
        );
    }

    let s3 = json!({"access_key_id": "tenant_b", "secret_access_key": "tenant_b",
                    "session_token": "tenant_b"});
    let Ok((Credentials::Static(keys), _)) = credentials("s3", s3, &secrets) else {
        panic!()
    };
    assert_eq!(keys.access_key_id.expose(), "tenant_b");
    assert_eq!(keys.secret_access_key.expose(), "tenant_b");
    assert_eq!(keys.session_token.unwrap().expose(), "tenant_b");
}

#[test]
fn credential_documents() {
    let resolve = |provider: &str, doc: &str| credentials(provider, json!("c"), &[("c", doc)]);
    let bearer = Credentials::Bearer(Secret::new("t"));
    for doc in [
        "t",
        " t\n",
        r#"{"token": "t"}"#,
        r#"{"type": "bearer", "access_token": "t"}"#,
        r#"{"type": "gcs", "data": {"token": "t"}}"#,
    ] {
        assert_eq!(resolve("gcs", doc), Ok((bearer.clone(), None)), "{doc}");
    }
    assert_eq!(
        resolve("gcs", r#"{"token": "t", "project_id": "p"}"#),
        Ok((bearer, Some("p".into())))
    );
    let (credentials, project) = resolve("gcs", &google_key().to_string()).unwrap();
    assert_eq!(credentials.mode(), "service_account");
    assert_eq!(project.as_deref(), Some("key-project"));
    assert!(resolve("s3", r#"{"access_key_id": "a", "secret_access_key": "b"}"#).is_ok());

    for (provider, doc) in [
        ("s3", "S3NTINEL"),
        ("gcs", ""),
        ("gcs", r#"{"token": "S3NTINEL""#),
        (
            "gcs",
            r#"{"type": "authorized_user", "refresh_token": "S3NTINEL"}"#,
        ),
        (
            "gcs",
            r#"{"type": "google_oauth", "data": {"token": "S3NTINEL"}}"#,
        ),
        ("gcs", r#"{"credential": "S3NTINEL"}"#),
        ("gcs", r#"{"data": "S3NTINEL"}"#),
        ("gcs", "{}"),
    ] {
        let e = err(resolve(provider, doc));
        assert!(!e.contains("S3NTINEL"), "{doc}: {e}");
    }
}

#[test]
fn debug_hides_secrets() {
    let (credentials, _) = credentials(
        "s3",
        json!({"access_key_id": "S3NTINEL1", "secret_access_key": "S3NTINEL2",
               "session_token": "S3NTINEL3"}),
        &[],
    )
    .unwrap();
    let text = format!("{credentials:?} {:?}", Secret::new("S3NTINEL"));
    assert!(!text.contains("S3NTINEL"), "{text}");
}

// ---- endpoint ----

const EMULATOR: (&str, &str) = ("STORAGE_EMULATOR_HOST", "localhost:4443");

#[test]
fn gcs_auth_by_endpoint() {
    let token = json!({"token": "t"});
    let none = json!({"mode": "none"});
    // (endpoint, no auth, mode none, token); `None` is an error.
    for (endpoint, absent, anonymous, given) in [
        (None, Some("gcp_adc"), Some("anonymous"), Some("bearer")),
        (
            Some("https://eu.googleapis.com"),
            Some("gcp_adc"),
            Some("anonymous"),
            Some("bearer"),
        ),
        (
            Some("http://fake:4443"),
            Some("anonymous"),
            Some("anonymous"),
            None,
        ),
        (
            Some("fake:4443"),
            Some("anonymous"),
            Some("anonymous"),
            None,
        ),
        (
            Some("https://gw.example/x"),
            None,
            Some("anonymous"),
            Some("bearer"),
        ),
        (Some("http://storage.googleapis.com"), None, None, None),
    ] {
        for (auth, want) in [
            (None, absent),
            (Some(&none), anonymous),
            (Some(&token), given),
        ] {
            let mut config = head("gcs");
            if let Some(endpoint) = endpoint {
                config["endpoint"] = json!(endpoint);
            }
            if let Some(auth) = auth {
                config["auth"] = auth.clone();
            }
            let got = plan_with(config, &[]).ok().map(|p| p.auth_mode);
            assert_eq!(got, want, "{endpoint:?} {auth:?}");
        }
    }
    // Every kind of explicit credential fails closed over plaintext, also
    // when the endpoint comes from the auth map.
    for auth in [
        json!({"mode": "gcp_adc"}),
        json!({"service_account_file": "/nonexistent"}),
        json!({"token": "t", "endpoint": "http://fake:4443"}),
    ] {
        let mut config = with(head("gcs"), json!({"auth": auth}));
        if config["auth"].get("endpoint").is_none() {
            config["endpoint"] = json!("http://fake:4443");
        }
        assert!(err(plan_with(config, &[])).contains("plaintext"));
    }
}

#[test]
fn emulator_is_anonymous_and_looks_nothing_up() {
    for host in [
        "localhost:4443",
        "http://localhost:4443/",
        "https://localhost:4443",
    ] {
        for auth in [
            json!({}),
            json!({"auth": "alias_that_does_not_exist"}),
            json!({"auth": {"token": "t"}}),
            json!({"auth": {"mode": "gcp_adc"}}),
            json!({"auth": {"service_account_file": "/nonexistent"}}),
            json!({"auth": {"token": "t", "endpoint": "https://elsewhere"}}),
        ] {
            let vars = [("STORAGE_EMULATOR_HOST", host)];
            let config = tool_config(with(head("gcs"), auth));
            let env = env_of(&vars);
            let p = plan(&config, &ctx(), &env).unwrap();
            assert_eq!(p.host, "localhost");
            assert_eq!(p.auth_mode, "anonymous");
            assert_eq!(p.endpoint_source, EndpointSource::EmulatorEnv);
            assert_eq!(p.service_account_file, None);
            assert_eq!(credential_alias(&config, &ctx(), &env).unwrap(), None);
        }
        // The shape of `auth` is still checked.
        for auth in [
            json!(""),
            json!(null),
            json!({"token": ""}),
            json!({"tokne": "t"}),
        ] {
            let config = with(head("gcs"), json!({"auth": auth}));
            assert!(plan_with(config, &[("STORAGE_EMULATOR_HOST", host)]).is_err());
        }
    }
    // The step's endpoint wins over the variable.
    let config = with(head("gcs"), json!({"endpoint": "http://other:1"}));
    let p = plan_with(config, &[EMULATOR]).unwrap();
    assert_eq!(
        (p.host.as_str(), p.endpoint_source),
        ("other", EndpointSource::Step)
    );
    // A blank variable is unset; an invalid one is an error, not a fallback.
    assert_eq!(
        plan_with(head("gcs"), &[("STORAGE_EMULATOR_HOST", " ")])
            .unwrap()
            .endpoint_source,
        EndpointSource::Default
    );
    assert!(err(plan_with(
        head("gcs"),
        &[("STORAGE_EMULATOR_HOST", "ftp://S3NTINEL")]
    ))
    .contains("STORAGE_EMULATOR_HOST is invalid"));

    let config = tool_config(with(head("gcs"), json!({"auth": "tenant_a"})));
    let alias = credential_alias(&config, &ctx(), &env_of(&[])).unwrap();
    assert_eq!(alias.as_deref(), Some("tenant_a"));
}

#[test]
fn s3_ignores_the_gcs_emulator_variable() {
    let keys = json!({"auth": {"access_key_id": "a", "secret_access_key": "b"}});
    let p = plan_with(
        with(head("s3"), keys),
        &[EMULATOR, ("AWS_ENDPOINT_URL_S3", "http://minio:9000")],
    )
    .unwrap();
    assert_eq!((p.host.as_str(), p.auth_mode), ("minio", "static"));
    assert_eq!(p.endpoint_source, EndpointSource::AwsEnv);
    // And the emulator does not make S3 anonymous.
    assert!(err(plan_with(head("s3"), &[EMULATOR])).contains("found no credentials"));
}

#[test]
fn s3_endpoint_region_and_host() {
    let host = |extra: Value, vars: &[(&str, &str)]| {
        plan_with(
            with(with(head("s3"), json!({"anonymous": true})), extra),
            vars,
        )
        .map(|p| (p.host, p.endpoint_source))
    };
    use EndpointSource::*;
    let both = [
        ("AWS_ENDPOINT_URL_S3", "http://a:1"),
        ("AWS_ENDPOINT_URL", "http://b:1"),
    ];
    for (extra, vars, want, source) in [
        (
            json!({}),
            &[][..],
            "bkt.s3.us-east-1.amazonaws.com",
            Default,
        ),
        (
            json!({"region": "eu-west-1"}),
            &[],
            "bkt.s3.eu-west-1.amazonaws.com",
            Default,
        ),
        (
            json!({"region": "cn-north-1"}),
            &[],
            "bkt.s3.cn-north-1.amazonaws.com.cn",
            Default,
        ),
        (
            json!({}),
            &[("AWS_REGION", "r-1")],
            "bkt.s3.r-1.amazonaws.com",
            Default,
        ),
        (
            json!({}),
            &[("AWS_DEFAULT_REGION", "r-2")],
            "bkt.s3.r-2.amazonaws.com",
            Default,
        ),
        (
            json!({"addressing": "path"}),
            &[],
            "s3.us-east-1.amazonaws.com",
            Default,
        ),
        (
            json!({"bucket": "a.b.c"}),
            &[],
            "s3.us-east-1.amazonaws.com",
            Default,
        ),
        (
            json!({"bucket": "a_b_c"}),
            &[],
            "s3.us-east-1.amazonaws.com",
            Default,
        ),
        (json!({}), &both, "a", AwsEnv),
        (json!({}), &both[1..], "b", AwsEnv),
        (json!({"endpoint": "http://c"}), &both, "c", Step),
        (
            json!({"endpoint": "https://gw.example/s3", "addressing": "virtual"}),
            &[],
            "bkt.gw.example",
            Step,
        ),
        (json!({"endpoint": "http://[::1]:9000"}), &[], "[::1]", Step),
    ] {
        assert_eq!(
            host(extra.clone(), vars),
            Ok((want.to_string(), source)),
            "{extra}"
        );
    }
    let ignored = [both[0], ("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "true")];
    assert_eq!(host(json!({}), &ignored).unwrap().1, Default);

    for extra in [
        json!({"region": "US"}),
        json!({"region": "a.evil.example/"}),
        json!({"region": "auto"}),
        json!({"addressing": "virtual", "bucket": "a.b.c"}),
        json!({"addressing": "virtual", "endpoint": "http://127.0.0.1:9000"}),
        json!({"addressing": "dns"}),
        json!({"endpoint": "http://u:S3NTINEL@h"}),
        json!({"endpoint": "http://h?S3NTINEL"}),
    ] {
        let e = err(host(extra.clone(), &[]));
        assert!(!e.contains("S3NTINEL"), "{extra}: {e}");
    }
    assert!(host(
        json!({"region": "auto", "endpoint": "https://r2.example"}),
        &[]
    )
    .is_ok());

    // An endpoint and region from the auth map; the step still wins.
    let auth = json!({"auth": {"mode": "none", "endpoint": "http://cred:1", "region": "r-3"}});
    let config = tool_config(with(head("s3"), auth));
    let parsed = config::parse(&config, &ctx()).ok().unwrap();
    let target = endpoint::resolve(&parsed, &ctx(), &env_of(&both))
        .ok()
        .unwrap();
    assert_eq!((target.region.as_str(), target.source), ("r-3", Credential));
}

#[test]
fn gcs_endpoint_must_be_the_server_root() {
    for endpoint in ["http://h:1/storage/v1", "http://h:1/upload/storage/v1/"] {
        let e = err(plan_with(
            with(head("gcs"), json!({"endpoint": endpoint})),
            &[],
        ));
        assert!(e.contains("server root"), "{e}");
    }
}

#[test]
fn s3_urls_keep_base_path_and_key() {
    let url = |extra: Value, key: &str| {
        let config = tool_config(with(with(head("s3"), json!({"anonymous": true})), extra));
        let parsed = config::parse(&config, &ctx()).ok().unwrap();
        let target = endpoint::resolve(&parsed, &ctx(), &env_of(&[]))
            .ok()
            .unwrap();
        target.s3_url(Some("bkt"), Some(key)).unwrap().to_string()
    };
    let path = json!({"endpoint": "https://gw.example:443/s3/"});
    assert_eq!(
        url(path.clone(), "a//b/"),
        "https://gw.example/s3/bkt/a//b/"
    );
    assert_eq!(url(path.clone(), "/a"), "https://gw.example/s3/bkt//a");
    assert_eq!(
        url(path, "a b+%é"),
        "https://gw.example/s3/bkt/a%20b%2B%25%C3%A9"
    );
    assert_eq!(
        url(json!({}), "/a"),
        "https://bkt.s3.us-east-1.amazonaws.com//a"
    );
}

#[test]
fn gcs_project_order() {
    let project = |extra: Value, vars: &[(&str, &str)]| {
        let config = tool_config(with(head("gcs"), extra));
        let parsed = config::parse(&config, &ctx()).ok().unwrap();
        endpoint::resolve(&parsed, &ctx(), &env_of(vars))
            .ok()
            .unwrap()
            .project
    };
    let env = [("GOOGLE_CLOUD_PROJECT", "e1"), ("GCLOUD_PROJECT", "e2")];
    let cred = json!({"auth": {"token": "t", "project": "c"}});
    assert_eq!(project(cred.clone(), &env).as_deref(), Some("c"));
    assert_eq!(project(json!({}), &env).as_deref(), Some("e1"));
    assert_eq!(project(json!({}), &env[1..]).as_deref(), Some("e2"));
    assert_eq!(project(json!({}), &[]), None);
    assert_eq!(
        project(cred.clone(), &[EMULATOR]).as_deref(),
        Some("test-project")
    );
    assert_eq!(project(cred, &[EMULATOR, env[1]]).as_deref(), Some("e2"));
    assert_eq!(
        project(json!({"endpoint": "http://h:1"}), &[]).as_deref(),
        Some("test-project")
    );
}

// ---- plan ----

#[test]
fn plan_reports_files() {
    let base = |op: &str| {
        json!({"provider": "gcs", "operation": op, "bucket": "bkt", "key": "k",
               "file_path": "../{{ 'x' }}.bin", "auth": {"service_account_file": "/sa.json"}})
    };
    let p = plan_with(base("object_put"), &[]).unwrap();
    assert_eq!(p.file, Some(("../x.bin".into(), FileAccess::Read)));
    assert_eq!(p.service_account_file, Some("/sa.json".into()));
    assert_eq!(p.host, "storage.googleapis.com");
    let p = plan_with(base("object_get"), &[]).unwrap();
    assert_eq!(p.file, Some(("../x.bin".into(), FileAccess::Write)));
    assert_eq!(plan_with(head("gcs"), &[]).unwrap().file, None);
}

#[test]
fn plan_uses_the_endpoint_of_the_credential() {
    let config = tool_config(with(head("s3"), json!({"auth": "a"})));
    let mut ctx = ctx();
    assert!(
        plan(&config, &ctx, &env_of(&[])).is_err(),
        "alias not resolved yet"
    );
    ctx.set_secret(
        "a",
        r#"{"access_key_id": "x", "secret_access_key": "y", "endpoint": "https://m.example:9"}"#,
    );
    let p = plan(&config, &ctx, &env_of(&[])).unwrap();
    assert_eq!(p.host, "m.example");
    assert_eq!(p.endpoint_source, EndpointSource::Credential);
}

// ---- payload, errors ----

#[test]
fn download_formats() {
    use super::config::ContentFormat::*;
    let decode = |bytes: &[u8], format, content_type: &str, encoded| {
        payload::decode(bytes.to_vec(), format, Some(content_type), encoded)
    };
    let json_type = "application/json; charset=utf-8";
    for (bytes, format, content_type, encoded, want) in [
        (
            &b"{\"a\":1}"[..],
            Auto,
            json_type,
            false,
            ("json", json!({"a": 1})),
        ),
        (
            b"[1]",
            Auto,
            "application/problem+JSON",
            false,
            ("json", json!([1])),
        ),
        (b"{bad", Auto, json_type, false, ("text", json!("{bad"))),
        (b"007", Auto, "text/plain", false, ("text", json!("007"))),
        (
            b"\xff",
            Auto,
            "text/plain",
            false,
            ("base64", json!("/w==")),
        ),
        (b"ok", Auto, json_type, true, ("base64", json!("b2s="))),
        (
            b"ok",
            Base64,
            "text/plain",
            false,
            ("base64", json!("b2s=")),
        ),
        (b"1", Text, json_type, false, ("text", json!("1"))),
        (b"1", Json, "text/plain", false, ("json", json!(1))),
    ] {
        assert_eq!(decode(bytes, format, content_type, encoded).unwrap(), want);
    }
    assert!(decode(b"\xff", Text, "", false).is_err());
    assert!(decode(b"x", Json, "", false).is_err());
    assert!(decode(b"x", Text, "", true).is_err());
}

#[test]
fn a_directory_is_not_a_destination() {
    let dir = tempfile::tempdir().unwrap();
    assert!(payload::check_destination(&GetDest::File(dir.path().into())).is_err());
    assert!(payload::check_destination(&GetDest::File(dir.path().join("new/x"))).is_ok());
}

/// Kinds that mean a bad `file_path` before a download starts are I/O errors
/// once it is being written.
#[tokio::test]
async fn failed_writes_of_a_running_download_are_io_errors() {
    use std::io::{self, ErrorKind};
    use std::pin::Pin;
    use std::task::{Context, Poll};

    /// Fails to flush, and to write if `.1`.
    struct Broken(ErrorKind, bool);
    impl tokio::io::AsyncWrite for Broken {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(if self.1 {
                Err(io::Error::new(self.0, "S3NTINEL"))
            } else {
                Ok(buf.len())
            })
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Err(io::Error::new(self.0, "S3NTINEL")))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    let server = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::any())
        .respond_with(wiremock::ResponseTemplate::new(200).set_body_string("data"))
        .mount(&server)
        .await;
    let parsed = parsed(with(head("s3"), json!({"anonymous": true})))
        .ok()
        .unwrap();
    let target = endpoint::resolve(&parsed, &ctx(), &env_of(&[]))
        .ok()
        .unwrap();
    let client = ObjectStoreClient::new(|b| b.no_proxy()).unwrap();
    let unsettled = Arc::new(AtomicBool::new(false));
    let call = Call {
        client: &client,
        target: &target,
        operation: parsed.operation,
        bucket: None,
        key: None,
        unsettled: &unsettled,
        secrets: Vec::new(),
    };
    for kind in [
        ErrorKind::PermissionDenied,
        ErrorKind::NotFound,
        ErrorKind::NotADirectory,
        ErrorKind::IsADirectory,
        ErrorKind::StorageFull,
    ] {
        for on_write in [true, false] {
            let url = server.uri().parse().unwrap();
            let request = client.request(reqwest::Method::GET, url).build().unwrap();
            let resp = client.read(request).await.unwrap();
            let e = payload::write_body(&call, resp, &mut Broken(kind, on_write))
                .await
                .unwrap_err();
            assert!(matches!(e, ToolError::Io(_)), "{kind}: {e:?}");
            assert!(!e.to_string().contains("S3NTINEL"), "{e}");
        }
    }
}

#[test]
fn error_codes_never_repeat_a_credential() {
    let parsed = parsed(with(head("s3"), json!({"anonymous": true})))
        .ok()
        .unwrap();
    let target = endpoint::resolve(&parsed, &ctx(), &env_of(&[]))
        .ok()
        .unwrap();
    let client = ObjectStoreClient::new(|b| b).unwrap();
    let unsettled = Arc::new(AtomicBool::new(false));
    let call = Call {
        client: &client,
        target: &target,
        operation: parsed.operation,
        bucket: None,
        key: None,
        unsettled: &unsettled,
        secrets: ["Key", "Denied12345", "Odd", "SlowDown"]
            .map(Secret::new)
            .to_vec(),
    };
    for (code, safe) in [
        ("NoSuchKey", true),
        ("AccessDenied", true),
        ("SlowDown", false), // well known, but exactly a credential
        ("SomeOtherCode", true),
        ("OddCode", true), // short credentials only match exactly
        ("Odd", false),
        ("xDenied12345x", false),
        ("has space", false),
        ("", false),
    ] {
        assert_eq!(call.is_safe_code(code), safe, "{code}");
    }
    assert!(!call.is_safe_code(&"a".repeat(65)));
}

#[test]
fn a_timeout_is_ambiguous_only_when_a_change_may_have_been_sent() {
    let e = timed_out(Provider::S3, Operation::ObjectPut, 5, true);
    assert!(matches!(e, ToolError::AmbiguousSideEffect(_)) && !e.is_retryable());
    assert!(e.to_string().contains("may have taken effect"));
    let e = timed_out(Provider::S3, Operation::ObjectPut, 5, false);
    assert!(matches!(e, ToolError::Timeout(5)) && e.is_retryable());
}

/// A provider that is compiled out is a clear configuration error, from both
/// an execution and [`super::plan`]; the tool itself stays registered.
#[tokio::test]
async fn a_disabled_provider_says_how_to_enable_it() {
    for (provider, enabled) in [("gcs", cfg!(feature = "gcs")), ("s3", cfg!(feature = "s3"))] {
        let extra = json!({"endpoint": "http://127.0.0.1:1", "anonymous": true});
        let config = tool_config(with(head(provider), extra));
        let planned = super::plan(&config, &ctx(), &|_| None);
        let alias = super::credential_alias(&config, &ctx(), &|_| None);
        if enabled {
            assert_eq!(planned.unwrap().host, "127.0.0.1");
            assert_eq!(alias.unwrap(), None);
            continue;
        }
        let want = format!("rebuild with --features {provider}");
        assert!(planned.unwrap_err().to_string().contains(&want));
        assert!(alias.unwrap_err().to_string().contains(&want));
        let registry = crate::tools::create_default_registry();
        let e = registry
            .execute_from_config(&config, &ctx())
            .await
            .unwrap_err();
        assert!(matches!(e, ToolError::Configuration(_)), "{e}");
        assert!(e.to_string().contains(&want), "{e}");
    }
}

/// A GCS response that repeats the bearer token.  This is a unit test because
/// the tool refuses to send a token to a plaintext mock, so the token is put
/// into the call directly.
#[cfg(feature = "gcs")]
#[tokio::test]
async fn gcs_responses_never_leak_the_bearer_token() {
    use wiremock::{matchers::any, Mock, MockServer, ResponseTemplate};
    // Well-known codes and an unknown one, each being the token itself.
    for token in [
        "authError",
        "backendError",
        "rateLimitExceeded",
        "tenantSecret1",
    ] {
        for (operation, status) in [
            ("object_get", 403),
            ("object_get", 503),
            ("object_delete", 403),
            ("object_delete", 503),
        ] {
            let server = MockServer::start().await;
            Mock::given(any())
                .respond_with(
                    ResponseTemplate::new(status)
                        .insert_header("x-amz-bucket-region", token)
                        .set_body_json(json!({"error": {
                            "message": token, "errors": [{"reason": token, "message": token}]
                        }})),
                )
                .mount(&server)
                .await;
            let config = json!({"provider": "gcs", "operation": operation, "bucket": "bkt",
                                "key": "k", "endpoint": server.uri()});
            let parsed = parsed(config).ok().unwrap();
            let target = endpoint::resolve(&parsed, &ctx(), &env_of(&[]))
                .ok()
                .unwrap();
            let client = ObjectStoreClient::new(|b| b).unwrap();
            let unsettled = Arc::new(AtomicBool::new(false));
            let call = Call {
                client: &client,
                target: &target,
                operation: parsed.operation,
                bucket: Some("bkt"),
                key: Some("k"),
                unsettled: &unsettled,
                secrets: vec![Secret::new(token)],
            };
            let outcome = gcs::Gcs {
                call: &call,
                token: None,
            }
            .run(parsed.request)
            .await;
            let seen = match outcome {
                Ok(o) => {
                    let data = o.result.data.as_ref().unwrap();
                    assert_eq!(data["error"]["code"], Value::Null);
                    format!(
                        "{:?} {}",
                        o.result,
                        serde_json::to_string(&o.result).unwrap()
                    )
                }
                Err(e) => format!("{e} {e:?} {e:#}"),
            };
            assert!(seen.contains(&format!("HTTP {status}")), "{seen}");
            assert!(!seen.contains(token), "{token}: {seen}");
        }
    }
}
