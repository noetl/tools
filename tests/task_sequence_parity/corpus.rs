//! Pipelines whose outcome must not depend on the `object_store` support of
//! `task_sequence`: none of their tasks is an `object_store` one.
//!
//! Uses only `serde_json`, so that the expected outcomes can be recorded with
//! an older version of the crate.

use serde_json::{json, Value};

pub struct Case {
    pub name: String,
    /// The `task_sequence` config.
    pub tasks: Value,
    /// Execute under the provenance handshake.
    pub handshake: bool,
}

/// Context variables.  `v*` are recursive: each render uncovers the next.
pub fn variables() -> Value {
    json!({
        "k": "noop", "seq": "task_sequence", "bad_kind": "no_such_tool", "k2": "{{ k }}",
        "x": "X", "n": 7, "digits": "007",
        "v1": "{{ x }}", "v2": "{{ v1 }}", "v3": "{{ v2 }}",
        "bad": "{{ 'DETAIL' | nofilter }}", "bad2": "{{ bad }}", "bad3": "{{ bad2 }}",
        "task": {"kind": "{{ k }}", "message": "{{ v2 }}"},
        "bad_task": {"kind": "{{ k }}", "message": "{{ bad }}"},
        "late_task": {"kind": "{{ late }}", "message": "{{ v2 }}"},
        "list": [{"t": {"kind": "{{ k }}", "message": "{{ v2 }}"}}],
        "seq_task": {"kind": "{{ seq }}",
                     "tasks": [{"t": {"kind": "{{ k }}", "message": "{{ v2 }}"}}]}
    })
}

fn merge(mut a: Value, b: Value) -> Value {
    let map = a.as_object_mut().unwrap();
    map.extend(b.as_object().unwrap().clone());
    a
}

/// `text` inside `layers` raw blocks: that many renders leave `text` itself.
fn raw(layers: usize, text: &str) -> String {
    // A raw block ends at the first `endraw`, so inner layers are written as
    // string expressions, which are peeled one per render just the same.
    let mut text = text.to_string();
    for _ in 0..layers {
        text = match text.contains("endraw") {
            true => format!("{{{{ {} }}}}", Value::from(text.as_str())),
            false => format!("{{% raw %}}{text}{{% endraw %}}"),
        };
    }
    text
}

/// `(name, fields that depend on how often they are rendered)`.
fn payloads() -> Vec<(String, Value)> {
    let mut out = vec![
        ("plain".to_string(), json!({"message": "m {{ x }}"})),
        ("digits".into(), json!({"message": "{{ digits }}"})),
        // Text that parses as JSON changes its type at the second render.
        (
            "json".into(),
            json!({"result": {"a": "0{{ n }}", "b": "{\"n\": {{ n }}}"}}),
        ),
        (
            "set".into(),
            json!({"message": "m", "set": {"out": raw(1, "{{ output.message }}")}}),
        ),
        (
            "set_bad".into(),
            json!({"message": "m", "set": {"out": raw(2, "{{ x | nofilter }}")}}),
        ),
        (
            "input".into(),
            json!({"input": {"i": "{{ v2 }}"}, "message": "{{ i }}"}),
        ),
        (
            "input_bad".into(),
            json!({"input": {"i": "{{ bad }}"}, "message": "{{ i }}"}),
        ),
        ("retry_bad".into(), json!({"retry": {"nope": 1}})),
        // Not a pipeline: plain data of another tool.
        (
            "tasks".into(),
            json!({"tasks": [{"q": {"kind": "{{ k }}", "message": "{{ bad }}"}}]}),
        ),
        (
            "policy".into(),
            json!({"message": "{{ bad2 }}", "spec": {"policy": {"rules": [
                {"when": "{{ output.status == 'error' }}",
                 "then": {"do": "continue", "set": {"seen": "{{ v1 }}"}}}]}}}),
        ),
    ];
    for name in ["v1", "v2", "v3", "bad", "bad2", "bad3"] {
        out.push((
            name.into(),
            json!({"message": format!("a {{{{ {name} }}}}")}),
        ));
    }
    for layers in 1..=4 {
        out.push((
            format!("raw{layers}"),
            json!({"message": raw(layers, "{{ x }}")}),
        ));
        let bad = raw(layers, "{{ 'DETAIL' | nofilter }}");
        out.push((format!("raw{layers}_bad"), json!({"message": bad})));
    }
    // The reviewer's case, with a literally nested pair of raw blocks.
    out.push((
        "nested_raw_bad".into(),
        json!({"message": "{% raw %}{% raw %}{{ 'DETAIL' | nofilter }}{% endraw %}{{ '{% endraw %}' }}"}),
    ));
    out
}

/// `(name, tasks before it, fields of the task)`.
fn kinds() -> Vec<(&'static str, Vec<Value>, Value)> {
    let set = |set: Value| vec![json!({"s": {"kind": "noop", "set": set}})];
    vec![
        ("literal", vec![], json!({"kind": "noop"})),
        ("variable", vec![], json!({"kind": "{{ k }}"})),
        (
            "block",
            vec![],
            json!({"kind": "{% if n %}noop{% endif %}"}),
        ),
        ("recursive", vec![], json!({"kind": "{{ k2 }}"})),
        ("missing_tool", vec![], json!({"kind": "{{ bad_kind }}"})),
        ("undefined", vec![], json!({"kind": "{{ late }}"})),
        (
            "own_input",
            vec![],
            json!({"kind": "{{ late }}", "args": {"late": "noop"}}),
        ),
        (
            "sibling",
            set(json!({"late": "noop"})),
            json!({"kind": "{{ late }}"}),
        ),
        (
            "sibling_same",
            set(json!({"k": "noop"})),
            json!({"kind": "{{ k }}"}),
        ),
        (
            "sibling_other",
            set(json!({"k": "no_such_tool"})),
            json!({"kind": "{{ k }}"}),
        ),
        (
            "sibling_label",
            vec![json!({"k": {"kind": "noop"}})],
            json!({"kind": "{{ k }}"}),
        ),
    ]
}

fn seq(kind: &str, tasks: Value) -> Value {
    json!({"kind": kind, "tasks": tasks})
}

/// The task list at nesting depths 0 to 3, also through templated sequences.
fn nestings(tasks: &Value) -> Vec<Value> {
    let one = |spec: Value| json!([{"a": spec}]);
    let forgiving = json!({"spec": {"policy": {"rules": [
        {"else": {"then": {"do": "continue"}}}]}}});
    vec![
        tasks.clone(),
        one(seq("task_sequence", tasks.clone())),
        one(json!({"kind": "task_sequence", "tool_config": tasks, "input": {"x": "Y"}})),
        one(seq(
            "task_sequence",
            one(seq("task_sequence", tasks.clone())),
        )),
        one(seq("task_sequence", one(seq("{{ seq }}", tasks.clone())))),
        // A rule never sees a render failure of its own sequence.
        one(merge(
            seq(
                "task_sequence",
                one(merge(
                    seq("task_sequence", tasks.clone()),
                    forgiving.clone(),
                )),
            ),
            forgiving,
        )),
        one(seq(
            "task_sequence",
            one(seq("task_sequence", one(seq("{{ seq }}", tasks.clone())))),
        )),
    ]
}

pub fn cases() -> Vec<Case> {
    let mut lists: Vec<(String, Value)> = Vec::new();
    for (kind, before, fields) in kinds() {
        for (payload, extra) in payloads() {
            // `own_input` has bindings of its own already.
            let mut tasks = before.clone();
            tasks.push(json!({"t": merge(extra, fields.clone())}));
            lists.push((format!("{kind}/{payload}"), json!(tasks)));
        }
    }
    let set = json!({"s": {"kind": "noop", "set": {"late": "noop"}}});
    for name in ["task", "bad_task", "late_task", "seq_task"] {
        lists.push((
            format!("whole/{name}"),
            json!([set, {"t": format!("{{{{ {name} }}}}")}]),
        ));
        lists.push((
            format!("entry/{name}"),
            json!([set, format!("{{{{ {{'t': {name}}} }}}}")]),
        ));
        lists.push((
            format!("text/{name}"),
            json!(format!("[{{\"t\": {{{{ {name} | tojson }}}}}}]")),
        ));
    }
    lists.push(("list".into(), json!("{{ list }}")));

    let mut cases = Vec::new();
    for (name, tasks) in lists {
        for (depth, tasks) in nestings(&tasks).into_iter().enumerate() {
            if !tasks.is_array() {
                continue;
            }
            for handshake in [false, true] {
                let mode = if handshake { "handshake" } else { "plain" };
                cases.push(Case {
                    name: format!("{name}/{mode}/{depth}"),
                    tasks: tasks.clone(),
                    handshake,
                });
            }
        }
    }
    cases
}
