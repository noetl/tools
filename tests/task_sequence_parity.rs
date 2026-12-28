//! `task_sequence` pipelines without an `object_store` task behave exactly as
//! they did before that tool existed: same results, same failures, same error
//! texts.  `task_sequence_parity/main.json` has the outcomes of `main` at
//! 293bdd1, recorded by running `corpus.rs` against that version.

use noetl_tools::context::ExecutionContext;
use noetl_tools::error::ToolError;
use noetl_tools::provenance::ConfigProvenance;
use noetl_tools::registry::{Tool, ToolConfig};
use noetl_tools::result::ToolResult;
use noetl_tools::tools::TaskSequenceTool;
use serde_json::{json, Value};

#[path = "task_sequence_parity/corpus.rs"]
mod corpus;

/// The failure of a task that might have been an `object_store` one.
const REDACTED: &str = "the 'kind' of a task, or a value of that task, failed to render (the \
                        template and the error detail are not echoed)";

async fn run(tasks: &Value, vars: &Value, handshake: bool) -> Result<ToolResult, ToolError> {
    let mut ctx = ExecutionContext::default();
    for (name, value) in vars.as_object().unwrap() {
        ctx.set_variable(name, value.clone());
    }
    let config = ToolConfig {
        kind: "task_sequence".into(),
        config: tasks.clone(),
        timeout: None,
        retry: None,
        auth: None,
    };
    let tool = TaskSequenceTool::new();
    match handshake {
        true => {
            let p = ConfigProvenance::v1();
            tool.execute_with_provenance(&config, &ctx, &p).await
        }
        false => tool.execute(&config, &ctx).await,
    }
}

fn outcome(result: Result<ToolResult, ToolError>) -> Value {
    match result {
        Ok(r) => json!({"status": format!("{:?}", r.status), "data": r.data,
                        "error": r.error, "exit": r.exit_code}),
        Err(e) => json!({"err": format!("{e:?}")}),
    }
}

#[tokio::test]
async fn other_tools_behave_as_on_main() {
    let main: Value = serde_json::from_str(include_str!("task_sequence_parity/main.json")).unwrap();
    let recorded: usize = main["cases"]
        .as_object()
        .unwrap()
        .values()
        .map(|v| v.as_array().unwrap().len())
        .sum();
    let vars = corpus::variables();
    let cases = corpus::cases();
    assert_eq!(cases.len(), recorded, "the corpus changed: record it again");
    let mut seen = std::collections::HashMap::<String, usize>::new();
    let mut different = Vec::new();
    let mut without_detail = 0;
    let redacted = json!({"err": format!("{:?}", ToolError::Template(REDACTED.into()))});
    let is_template_error = |e: &str| e.starts_with("Template(");
    for case in &cases {
        let group = case.name.rsplit_once('/').unwrap().0;
        let at = seen.entry(group.to_string()).or_default();
        let index = main["cases"][group][*at].as_u64().unwrap() as usize;
        *at += 1;
        let got = outcome(run(&case.tasks, &vars, case.handshake).await);
        let want = &main["outcomes"][index];
        // Whether a sibling's result names `object_store` cannot be told
        // before it runs, so the same failure comes without its detail.
        let by_result = group.starts_with("sibling_label/") && !case.handshake;
        if by_result && got == redacted && want["err"].as_str().is_some_and(is_template_error) {
            without_detail += 1;
            continue;
        }
        if got != *want {
            different.push(format!(
                "{}: {}\n  main: {want}\n  here: {got}",
                case.name, case.tasks
            ));
        }
    }
    assert!(
        different.is_empty(),
        "{} of {} differ:\n{}",
        different.len(),
        cases.len(),
        different[..different.len().min(5)].join("\n")
    );
    assert_eq!(without_detail, 17);
}

/// The reviewed regression, spelled out: two raw layers around a failing
/// expression are gone after the enclosing sequence and the owning one
/// rendered the task, so the tool itself fails.
#[tokio::test]
async fn nested_raw_blocks_lose_one_layer_per_sequence() {
    let inner = "{{ 'DETAIL' | nofilter }}";
    let one = format!("{{% raw %}}{inner}{{% endraw %}}");
    let two = format!("{{{{ {} }}}}", Value::from(one.as_str()));
    let nested = |message: &str| {
        json!([{"o": {"kind": "task_sequence", "tasks": [
            {"t": {"kind": "{{ k }}", "message": message}}
        ]}}])
    };
    let vars = json!({"k": "noop"});
    for handshake in [false, true] {
        let e = run(&nested(&two), &vars, handshake).await.unwrap_err();
        assert!(matches!(e, ToolError::Template(_)), "{e:?}");
        assert_eq!(e.to_string().contains("nofilter"), !handshake, "{e}");
        // A third layer survives until the tool, which removes it.
        let three = format!("{{{{ {} }}}}", Value::from(two.as_str()));
        let result = run(&nested(&three), &vars, handshake).await.unwrap();
        assert_eq!(result.data.unwrap()["o"]["t"]["message"], inner);
    }
}

/// A task that cannot turn out to be `object_store` fails while the enclosing
/// sequence renders it, before anything in the pipeline runs.
#[tokio::test]
async fn a_render_failure_comes_before_any_side_effect() {
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join("ran");
    let touch = json!({"kind": "shell", "command": format!("touch '{}'", marker.display())});
    let task = json!({"kind": "{{ k }}", "message": "{{ 'DETAIL' | nofilter }}"});
    let own = json!({"kind": "{{ late }}", "input": {"late": "{{ k }}"},
                     "message": "{{ 'DETAIL' | nofilter }}"});
    for handshake in [false, true] {
        for task in [&task, &own] {
            let inner = json!([{"s": touch}, {"t": task}]);
            let deep = json!([{"o": {"kind": "task_sequence", "tasks": [
                {"p": {"kind": "task_sequence", "tasks": inner}}
            ]}}]);
            let e = run(&deep, &json!({"k": "noop"}), handshake).await;
            assert!(matches!(e, Err(ToolError::Template(_))), "{e:?}");
            assert!(!marker.exists(), "{task}");
        }
    }
    // The marker works.
    let ok = json!([{"o": {"kind": "task_sequence", "tasks": [{"s": touch}]}}]);
    assert!(run(&ok, &json!({}), false).await.unwrap().is_success());
    assert!(marker.exists());
}

/// The same if only an earlier sibling decides the `kind`: that sibling, which
/// has a side effect, must not run first.
#[tokio::test]
async fn a_sibling_that_sets_the_kind_does_not_run_before_a_render_failure() {
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join("ran");
    let command = format!("echo object_store; touch '{}'", marker.display());
    let touch = |extra: Value| {
        let mut spec = json!({"kind": "shell", "command": command});
        spec.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        json!({"s": spec})
    };
    let task = |kind: &str| json!({"t": {"kind": kind, "message": "{{ 'DETAIL' | nofilter }}"}});
    let rule = |then: Value| json!({"policy": {"rules": [{"else": {"then": then}}]}});
    let raw_output = "{% raw %}{{ output.stdout | trim }}{% endraw %}";
    let store = json!({"set": {"late": "object_store"}});
    let pipelines = [
        // The sibling names another tool.
        json!([touch(json!({"set": {"late": "noop"}})), task("{{ late }}")]),
        json!([
            touch(json!({"set": {"late": "{{ k }}"}})),
            task("{{ late }}")
        ]),
        json!([
            touch(json!({"set": {"c.late": "noop"}})),
            task("{{ c.late }}")
        ]),
        json!([touch(json!({"set": {"late": "noop"}})),
               {"t": {"kind": "{{ mine }}", "input": {"mine": "{{ late }}"},
                      "message": "{{ 'DETAIL' | nofilter }}"}}]),
        // Its result does, or a rule that need not match.
        json!([
            touch(json!({"set": {"late": raw_output}})),
            task("{{ late }}")
        ]),
        json!([touch(json!({})), task("{{ s.stdout | trim }}")]),
        json!([
            touch(json!({"spec": rule(json!({"set": {"late": "object_store"}}))})),
            task("{{ late }}")
        ]),
        // It names `object_store`, but another entry can come in between, a
        // jump can skip it, or a later entry can set another kind.
        json!([touch(store.clone()), {"u": {"kind": "noop", "set": {"late": "noop"}}},
               task("{{ late }}")]),
        json!([
            touch(json!({"spec": rule(json!({"do": "jump", "to": "t"}))})),
            {"u": {"kind": "noop", "set": {"late": "object_store"}}},
            task("{{ late }}")
        ]),
        json!([touch(store.clone()), {"m": {"kind": "noop"}}, task("{{ late }}"),
               {"u": {"kind": "noop", "set": {"late": "noop"},
                      "spec": rule(json!({"do": "jump", "to": "m"}))}}]),
        // Another task fails to render besides an `object_store` one.
        json!([touch(store.clone()), task("{{ late }}"), task("noop")]),
        // The entry around it is a pipeline only if the sibling says so.
        json!([touch(json!({"set": {"late": "noop", "q": "object_store"}})),
               {"p": {"kind": "{{ late }}", "tasks": [task("{{ q }}")]}}]),
        json!([touch(json!({"set": {"late": "task_sequence", "q": "noop"}})),
               {"p": {"kind": "{{ late }}", "tasks": [task("{{ q }}")]}}]),
    ];
    let seq = |tasks: Value| json!({"kind": "task_sequence", "tasks": tasks});
    for tasks in pipelines {
        let one = json!([{"o": seq(tasks)}]);
        let two = json!([{"a": seq(one.clone())}]);
        let three = json!([{"a": seq(two.clone())}]);
        // The side effect can also be further out than the task.
        let mut outside = one.clone();
        let inner = outside[0]["o"]["tasks"].as_array_mut().unwrap();
        let rest = inner.split_off(1);
        inner.push(json!({"p": seq(json!(rest))}));
        let mut nested = vec![one, two, three];
        // A jump would not find its target there.
        if !outside.to_string().contains("jump") {
            nested.push(outside);
        }
        for deep in nested {
            for handshake in [false, true] {
                let e = run(&deep, &json!({"k": "noop"}), handshake).await;
                assert!(matches!(e, Err(ToolError::Template(_))), "{deep}: {e:?}");
                assert!(!marker.exists(), "{handshake} {deep}");
            }
        }
    }
    // Without the failure the sibling does run.
    let fine = json!([{"o": seq(json!([touch(store), {"t": {"kind": "noop"}}]))}]);
    assert!(run(&fine, &json!({}), false).await.unwrap().is_success());
    assert!(marker.exists());
}
