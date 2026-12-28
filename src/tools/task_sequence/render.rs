//! How a sequence renders the config of a sequence nested in it.
//!
//! Every enclosing sequence renders a nested pipeline once, whole, before the
//! sequence that owns an entry dispatches it.  An `object_store` entry must
//! render exactly once instead, by its own tool, and whether an entry is one
//! may be known only when it is dispatched: its `kind` can be a template that
//! reads its own `input:` or what an earlier sibling `set:`.
//!
//! So both forms exist side by side.  The config itself always holds what
//! those renders produce, with every render applied.  Next to it, out of band,
//! a [`Carry`] holds the unrendered form of each entry that may still become
//! an `object_store` task.  The dispatch picks one: an `object_store` entry
//! uses the unrendered form, anything else runs from the config as if there
//! were no carry.
//!
//! A render that fails in such an entry must not fail an `object_store` task,
//! which never needed it.  For any other tool it must fail the sequence before
//! an entry runs, as earlier entries can have side effects.  So the render
//! itself decides, from what is [`Known`] about the variables the entry will
//! see: a `set:` counts if its value does not depend on a result.  The
//! [`Failure`] is carried only if the entry is certain to be an `object_store`
//! task whenever it is reached.  If that cannot be told without running
//! something, the sequence fails.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::{Map, Value};

use crate::context::ExecutionContext;
use crate::error::ToolError;
use crate::provenance::ConfigProvenance;
use crate::registry::OBJECT_STORE_KIND;
use crate::template::TemplateEngine;

pub(super) const SEQUENCE_KIND: &str = "task_sequence";

/// What is known about the entries of a pipeline besides its rendered config,
/// by position and label.  An entry that cannot involve `object_store` is
/// absent, even if its rendered `kind` has that name.  A pipeline as its author
/// wrote it has no carry at all (`None` where a function takes one).
pub(super) type Carry = BTreeMap<(usize, String), Carried>;

/// Deliberately not `Debug`: `raw` can hold credentials.
#[derive(Clone, Default)]
pub(super) struct Carried {
    /// The entry to use if it is an `object_store` task; `None` if it cannot
    /// be one and only `children` matter.
    pub(super) raw: Option<Value>,
    /// Why the rendered form does not exist.  The config then holds only the
    /// entry's `kind`, and the entry is an `object_store` task.
    pub(super) error: Option<Failure>,
    /// The entries of the entry's own pipeline.
    pub(super) children: Carry,
}

/// A template failure in the render done by an enclosing sequence.
#[derive(Clone)]
pub(super) struct Failure {
    message: String,
    /// `message` is the handshake's fixed one already.
    fixed: bool,
}

impl Failure {
    /// The same failure for an entry whose `kind` does not resolve.
    pub(super) fn without_detail(&self) -> Self {
        let mut failure = self.clone();
        if let (false, ToolError::Template(message)) = (self.fixed, unknown_kind_error()) {
            failure.message = message;
        }
        failure
    }
}

impl From<Failure> for ToolError {
    fn from(failure: Failure) -> Self {
        ToolError::Template(failure.message)
    }
}

/// What an entry's `kind` names, seen from where the entry is dispatched.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum LateKind {
    ObjectStore,
    Sequence,
    /// Text that is again a template: data, not a name.
    Template,
    Other,
    /// It cannot be resolved, so nothing about the entry may be echoed.
    Unknown,
}

/// The error for a template that fails in an `object_store` entry: its
/// templates can carry credentials, and MiniJinja's message quotes them.
pub(super) fn object_store_template_error(_: ToolError) -> ToolError {
    ToolError::Template(
        "a value of an object_store task failed to render (the template and the error detail \
         are not echoed)"
            .into(),
    )
}

/// The same for an entry whose `kind` does not resolve: it might have been
/// meant to be an `object_store` task.
pub(super) fn unknown_kind_error() -> ToolError {
    ToolError::Template(
        "the 'kind' of a task, or a value of that task, failed to render (the template and the \
         error detail are not echoed)"
            .into(),
    )
}

pub(super) fn literal_kind(spec: &Value) -> Option<&str> {
    spec.get("kind")?.as_str()
}

fn is_template_text(value: &Value) -> bool {
    value.as_str().is_some_and(TemplateEngine::is_template)
}

/// Whether an entry is, or may turn out to be, an `object_store` task.
pub(super) fn may_be_object_store(spec: &Value) -> bool {
    literal_kind(spec).is_some_and(|k| k == OBJECT_STORE_KIND || TemplateEngine::is_template(k))
}

/// The key `parse_tasks` reads the pipeline from in an object config.
fn pipeline_key(map: &Map<String, Value>) -> Option<&'static str> {
    ["tool_config", "tasks"]
        .into_iter()
        .find(|key| map.contains_key(*key))
}

/// The bindings of an entry, as the dispatch reads them.
fn bindings(spec: &Value) -> Option<&Map<String, Value>> {
    spec.get("input").or_else(|| spec.get("args"))?.as_object()
}

/// `ctx` with the entry's bindings applied, and the keys that failed to render.
fn bound_context<'a>(
    engine: &TemplateEngine,
    spec: &'a Value,
    ctx: &ExecutionContext,
) -> (ExecutionContext, HashSet<&'a str>) {
    let mut bound = ctx.clone();
    let mut failed = HashSet::new();
    if let Some(input) = bindings(spec) {
        let value =
            TemplateEngine::build_context_with_overlay(&ctx.variables, ctx.template_metadata());
        for (key, template) in input {
            match engine.render_value_with(template, &value) {
                Ok(rendered) => {
                    bound.variables.insert(key.clone(), rendered);
                }
                Err(_) => {
                    failed.insert(key.as_str());
                }
            }
        }
    }
    (bound, failed)
}

/// What `spec`'s `kind` names when the entry is dispatched with `ctx`.
pub(super) fn late_kind(engine: &TemplateEngine, spec: &Value, ctx: &ExecutionContext) -> LateKind {
    let name = match literal_kind(spec) {
        Some(kind) if TemplateEngine::is_template(kind) => {
            let (bound, failed) = bound_context(engine, spec, ctx);
            let names = engine.variable_names(kind);
            if names.iter().any(|name| failed.contains(name.as_str())) {
                return LateKind::Unknown;
            }
            let value = TemplateEngine::build_context_with_overlay(
                &bound.variables,
                bound.template_metadata(),
            );
            match engine.render_value_with(&Value::from(kind), &value) {
                Ok(Value::String(name)) => name,
                Ok(_) => return LateKind::Other,
                Err(_) => return LateKind::Unknown,
            }
        }
        Some(kind) => kind.to_string(),
        None => return LateKind::Other,
    };
    match name.as_str() {
        OBJECT_STORE_KIND => LateKind::ObjectStore,
        SEQUENCE_KIND => LateKind::Sequence,
        name if TemplateEngine::is_template(name) => LateKind::Template,
        _ => LateKind::Other,
    }
}

fn first_failure_of(carried: &Carried) -> Option<&Failure> {
    carried
        .error
        .as_ref()
        .or_else(|| first_failure(&carried.children))
}

/// Whether the pipeline of the unrendered entry `spec`, run as a sequence with
/// `ctx`, has an `object_store` task.  Follows the `set:`s inside it as far as
/// they are known without running anything; what depends on a result counts
/// as no.
pub(super) fn leads_to_object_store(
    engine: &TemplateEngine,
    spec: &Value,
    ctx: &ExecutionContext,
) -> bool {
    let (mut ctx, _) = bound_context(engine, spec, ctx);
    let render = |value: &Value, ctx: &ExecutionContext| match is_template_text(value) {
        true => {
            let ctx =
                TemplateEngine::build_context_with_overlay(&ctx.variables, ctx.template_metadata());
            engine.render_value_with(value, &ctx).unwrap_or_default()
        }
        false => value.clone(),
    };
    let Some(map) = spec.as_object() else {
        return false;
    };
    let pipeline = pipeline_key(map).map(|key| render(&map[key], &ctx));
    for entry in pipeline.iter().filter_map(Value::as_array).flatten() {
        let entry = render(entry, &ctx);
        for (label, spec) in entry.as_object().into_iter().flatten() {
            let spec = render(spec, &ctx);
            match late_kind(engine, &spec, &ctx) {
                LateKind::ObjectStore => return true,
                LateKind::Sequence if leads_to_object_store(engine, &spec, &ctx) => return true,
                _ => {}
            }
            let (bound, _) = bound_context(engine, &spec, &ctx);
            ctx.variables.insert(label.clone(), Value::Null);
            for (key, value) in spec
                .get("set")
                .and_then(Value::as_object)
                .into_iter()
                .flatten()
            {
                let known = !value
                    .as_str()
                    .is_some_and(|s| engine.variable_names(s).contains("output"));
                let value = if known {
                    render(value, &bound)
                } else {
                    Value::Null
                };
                super::set_nested_var(&mut ctx.variables, key, value);
            }
        }
    }
    false
}

/// The first failure carried anywhere below, in pipeline order.
pub(super) fn first_failure(carry: &Carry) -> Option<&Failure> {
    carry.values().find_map(first_failure_of)
}

/// What is known, before a pipeline runs, about the variables an entry of it
/// will see when it is dispatched.
#[derive(Clone)]
struct Known<'a> {
    base: &'a ExecutionContext,
    /// Variables that will differ from `base`, with their values.
    changed: HashMap<String, Value>,
    /// Variables whose value depends on something that has to run.
    unknown: HashSet<String>,
    /// Any variable may be unknown.
    nothing: bool,
    /// Variables of this pipeline that stay unknown when an entry sets them,
    /// because a jump may skip that entry.
    skippable: HashSet<String>,
}

impl<'a> Known<'a> {
    fn new(base: &'a ExecutionContext) -> Self {
        Self {
            base,
            changed: HashMap::new(),
            unknown: HashSet::new(),
            nothing: false,
            skippable: HashSet::new(),
        }
    }

    fn all(&self, names: &HashSet<String>) -> bool {
        names.is_empty() || (!self.nothing && self.unknown.is_disjoint(names))
    }

    /// The variables; those that are not known have some value.
    fn context(&self) -> ExecutionContext {
        let mut ctx = self.base.clone();
        ctx.variables.extend(self.changed.clone());
        ctx
    }

    /// An `input:` binding.
    fn bind(&mut self, key: &str, value: Option<Value>) {
        match value {
            Some(value) => {
                self.unknown.remove(key);
                self.changed.insert(key.to_string(), value);
            }
            None => {
                self.unknown.insert(key.to_string());
            }
        }
    }

    /// A `set:` of a possibly dotted key.
    fn set(&mut self, key: &str, value: Option<Value>) {
        let root = root(key);
        match value {
            Some(value) if !self.skippable.contains(root) => {
                if key == root {
                    self.unknown.remove(root);
                } else if let (false, Some(old)) = (
                    self.changed.contains_key(root),
                    self.base.variables.get(root),
                ) {
                    self.changed.insert(root.to_string(), old.clone());
                }
                super::set_nested_var(&mut self.changed, key, value);
            }
            _ => {
                self.unknown.insert(root.to_string());
            }
        }
    }
}

fn root(key: &str) -> &str {
    key.split('.').next().unwrap_or(key)
}

fn has_template(value: &Value) -> bool {
    match value {
        Value::Object(map) => map.values().any(has_template),
        Value::Array(items) => items.iter().any(has_template),
        other => is_template_text(other),
    }
}

/// What running one pipeline entry can do to the variables and to the order of
/// the entries, whatever its result.
#[derive(Clone, Default)]
struct Effects {
    /// Variables it can set: its label, `set:` and policy rules.
    names: HashSet<String>,
    /// The subset that only a policy rule sets, so perhaps not.
    by_rule: HashSet<String>,
    /// It can `do: retry`.
    retries: bool,
    /// The labels it can `do: jump` to.
    jumps: Vec<String>,
    /// Some of this is the result of a template that is still to be rendered.
    opaque: bool,
}

impl Effects {
    fn add_spec(&mut self, set: Option<&Value>, policy: Option<&Value>) {
        match set {
            Some(Value::Object(map)) => {
                self.names.extend(map.keys().map(|k| root(k).to_string()));
            }
            Some(other) => self.opaque |= is_template_text(other),
            None => {}
        }
        if let Some(policy) = policy {
            self.add_policy(policy);
        }
    }

    fn add_policy(&mut self, value: &Value) {
        match value {
            Value::Object(map) => {
                for (key, value) in map {
                    match (key.as_str(), value) {
                        ("set", Value::Object(set)) => {
                            for key in set.keys() {
                                self.names.insert(root(key).to_string());
                                self.by_rule.insert(root(key).to_string());
                            }
                        }
                        ("when", _) => {}
                        ("do", Value::String(verb)) => match verb.as_str() {
                            "retry" => self.retries = true,
                            "jump" => match map.get("to").and_then(Value::as_str) {
                                Some(to) => {
                                    self.opaque |= TemplateEngine::is_template(to);
                                    self.jumps.push(to.to_string());
                                }
                                None => self.opaque |= map.get("to").is_some_and(has_template),
                            },
                            verb => self.opaque |= TemplateEngine::is_template(verb),
                        },
                        _ => self.add_policy(value),
                    }
                }
            }
            Value::Array(items) => items.iter().for_each(|item| self.add_policy(item)),
            other => self.opaque |= is_template_text(other),
        }
    }
}

/// The [`Effects`] of the entries of a pipeline, which decide what is known
/// before each of them.
struct Flow {
    entries: Vec<Effects>,
    /// An entry can run after a later one.
    repeats: bool,
}

impl Flow {
    /// `labels` has the label of each entry.  Prepares `known` for the first.
    fn new(entries: Vec<Effects>, labels: &[Option<&str>], known: &mut Known<'_>) -> Self {
        let index: HashMap<String, usize> = labels
            .iter()
            .enumerate()
            .filter_map(|(i, label)| Some((label.as_ref()?.to_string(), i)))
            .collect();
        let mut repeats = false;
        known.skippable.clear();
        known.nothing |= entries.iter().any(|e| e.opaque);
        for (at, entry) in entries.iter().enumerate() {
            repeats |= entry.retries;
            for to in &entry.jumps {
                match super::resolve_jump_target(to, at, &index) {
                    Some(target) if target > at => known
                        .skippable
                        .extend(entries.iter().flat_map(|e| e.names.iter().cloned())),
                    Some(_) => repeats = true,
                    None => {}
                }
            }
        }
        Self { entries, repeats }
    }

    /// If entry `at` can run again, what it and later ones set may be there.
    fn before(&self, at: usize, known: &mut Known<'_>) {
        if self.repeats {
            let later = self.entries[at..].iter().flat_map(|e| &e.names);
            known.unknown.extend(later.cloned());
        }
    }

    /// Entry `at` ran.  `sets` has the values of its `set:`, if known.
    fn after(
        &self,
        at: usize,
        label: &str,
        sets: BTreeMap<String, Option<Value>>,
        known: &mut Known<'_>,
    ) {
        known.bind(label, None);
        for (key, value) in sets {
            known.set(&key, value);
        }
        known
            .unknown
            .extend(self.entries[at].by_rule.iter().cloned());
    }
}

/// One render of a nested sequence's config by the sequence dispatching it.
pub(super) struct Pass<'a> {
    engine: &'a TemplateEngine,
    ctx: &'a ExecutionContext,
    value: minijinja::Value,
    handshake: bool,
}

impl<'a> Pass<'a> {
    pub(super) fn new(
        engine: &'a TemplateEngine,
        ctx: &'a ExecutionContext,
        handshake: bool,
    ) -> Self {
        let value =
            TemplateEngine::build_context_with_overlay(&ctx.variables, ctx.template_metadata());
        Self {
            engine,
            ctx,
            value,
            handshake,
        }
    }

    /// Render the config of a nested sequence.  `carry` belongs to `config`,
    /// if that has been rendered before; the result has its own.
    ///
    /// `p` is the provenance of that sequence (noetl/tools#141; empty outside
    /// the handshake).  Every key that the entry, or a descendant entry,
    /// claims as credential-injected is kept verbatim and never evaluated;
    /// the level that dispatches the descendant then handles it exactly like
    /// a direct entry.  Descendants are matched with
    /// [`ConfigProvenance::for_task`]`(index, label)` at each level, through
    /// entries whose literal `kind` is `task_sequence`.
    pub(super) fn sequence(
        &self,
        config: &Value,
        carry: Option<&Carry>,
        p: &ConfigProvenance,
    ) -> Result<(Value, Carry), Failure> {
        match config {
            Value::Object(map) => self.map(map, carry, p, p, Some(Known::new(self.ctx))),
            Value::Array(entries) => self.entries(entries, carry, p, Known::new(self.ctx)),
            other => {
                let rendered = self.render(other)?;
                let carry = finished_pipeline(&rendered);
                Ok((rendered, carry))
            }
        }
    }

    fn failure(&self, e: ToolError) -> Failure {
        let e = match self.handshake {
            true => crate::tools::subscription::redacted_template_error(e),
            false => e,
        };
        let message = match e {
            ToolError::Template(message) => message,
            other => other.to_string(),
        };
        Failure {
            message,
            fixed: self.handshake,
        }
    }

    fn render(&self, value: &Value) -> Result<Value, Failure> {
        self.engine
            .render_value_with(value, &self.value)
            .map_err(|e| self.failure(e))
    }

    /// Render an entry's fields.  Its pipeline, if it has one and `known` (for
    /// the start of that pipeline) is given, is rendered entry by entry; the
    /// values are the same.
    fn map(
        &self,
        map: &Map<String, Value>,
        carry: Option<&Carry>,
        p: &ConfigProvenance,
        children: &ConfigProvenance,
        known: Option<Known<'_>>,
    ) -> Result<(Value, Carry), Failure> {
        let pipeline = known.and_then(|known| Some((pipeline_key(map)?, known)));
        let mut out = Map::with_capacity(map.len());
        let mut out_carry = Carry::new();
        for (key, value) in map {
            let rendered = match (&pipeline, value) {
                _ if p.is_credential_injected(key) => value.clone(),
                (Some((k, known)), Value::Array(entries)) if k == key => {
                    let (rendered, carry) =
                        self.entries(entries, carry, children, known.clone())?;
                    out_carry = carry;
                    rendered
                }
                (Some((k, _)), _) if k == key => {
                    let rendered = self.render(value)?;
                    out_carry = finished_pipeline(&rendered);
                    rendered
                }
                _ => self.render(value)?,
            };
            out.insert(key.clone(), rendered);
        }
        Ok((Value::Object(out), out_carry))
    }

    fn entries(
        &self,
        entries: &[Value],
        carry: Option<&Carry>,
        p: &ConfigProvenance,
        mut known: Known<'_>,
    ) -> Result<(Value, Carry), Failure> {
        let at = |index: usize, label: &String| carry.and_then(|c| c.get(&(index, label.clone())));
        // The entries as they will be, as far as this render can tell.
        let shapes: Vec<Value> = entries
            .iter()
            .map(|entry| match is_template_text(entry) {
                true => self.render(entry).unwrap_or_default(),
                false => entry.clone(),
            })
            .collect();
        let effects = shapes
            .iter()
            .enumerate()
            .map(|(index, entry)| {
                let mut effects = Effects {
                    opaque: is_template_text(entry),
                    ..Effects::default()
                };
                for (label, spec) in entry.as_object().into_iter().flatten() {
                    effects.names.insert(label.clone());
                    self.add_effects(spec, carry.is_none(), at(index, label), &mut effects);
                }
                effects
            })
            .collect();
        let labels: Vec<_> = shapes.iter().map(first_label).collect();
        let flow = Flow::new(effects, &labels, &mut known);

        let mut out = Vec::with_capacity(entries.len());
        let mut out_carry = Carry::new();
        for (index, entry) in entries.iter().enumerate() {
            flow.before(index, &mut known);
            let rendered = if let Some(map) = entry.as_object() {
                let mut rendered = Map::with_capacity(map.len());
                for (label, spec) in map {
                    let (value, carried) = self.entry(
                        spec,
                        carry.is_none(),
                        at(index, label),
                        &p.for_task(index, label),
                        &known,
                    )?;
                    rendered.insert(label.clone(), value);
                    out_carry.extend(carried.map(|c| ((index, label.clone()), c)));
                }
                Value::Object(rendered)
            } else {
                let rendered = self.render(entry)?;
                finished_entry(index, &rendered, &mut out_carry);
                rendered
            };
            for (label, spec) in rendered.as_object().into_iter().flatten() {
                let carried = out_carry.get(&(index, label.clone()));
                let sets = self.sets(spec, carried, &known);
                flow.after(index, label, sets, &mut known);
            }
            out.push(rendered);
        }
        Ok((Value::Array(out), out_carry))
    }

    /// The effects of an entry in each form that it may run in.
    fn add_effects(
        &self,
        spec: &Value,
        written: bool,
        carried: Option<&Carried>,
        effects: &mut Effects,
    ) {
        let raw = match written {
            true => Some(spec).filter(|spec| may_be_object_store(spec)),
            false => carried.and_then(|c| c.raw.as_ref()),
        };
        if let Some(raw) = raw {
            effects.add_spec(raw.get("set"), raw.get("spec"));
        }
        if carried.is_some_and(|c| c.error.is_some()) {
            return;
        }
        // What fails to render here fails the sequence, or has only `raw`.
        let rendered = |value: &Value| self.render(value).ok();
        let whole = match is_template_text(spec) {
            true => rendered(spec).unwrap_or_default(),
            false => Value::Null,
        };
        effects.opaque |= is_template_text(&whole);
        let spec = if whole.is_null() { spec } else { &whole };
        let set = spec.get("set").and_then(rendered);
        let policy = spec.get("spec").and_then(rendered);
        effects.add_spec(set.as_ref(), policy.as_ref());
    }

    /// The `set:` of an entry that this render left as `spec` and `carried`:
    /// the value of each key, if it is known before the entry runs.
    fn sets(
        &self,
        spec: &Value,
        carried: Option<&Carried>,
        known: &Known<'_>,
    ) -> BTreeMap<String, Option<Value>> {
        let of = |spec: &Value, value: &dyn Fn(&Value) -> Option<Value>| {
            let set = spec.get("set").and_then(Value::as_object);
            set.into_iter()
                .flatten()
                .map(|(key, v)| (key.clone(), value(v)))
                .collect::<BTreeMap<_, _>>()
        };
        // Renders do not change what is no template (any more).
        let rendered = || of(spec, &literal);
        let Some(raw) = carried.and_then(|c| c.raw.as_ref()) else {
            return rendered();
        };
        let mut sets = of(raw, &|v| self.evaluate(raw, v, known));
        if self.verdict(raw, known) != Some(LateKind::ObjectStore) {
            // Either form may run.
            let other = rendered();
            for (key, value) in &mut sets {
                if other.get(key) != Some(value) {
                    *value = None;
                }
            }
            for key in other.into_keys() {
                sets.entry(key).or_insert(None);
            }
        }
        sets
    }

    /// The value of a template that the dispatch of the unrendered entry `raw`
    /// evaluates, once and with the entry's bindings.
    fn evaluate(&self, raw: &Value, value: &Value, known: &Known<'_>) -> Option<Value> {
        if !has_template(value) {
            return Some(value.clone());
        }
        let names = self.names(raw, value);
        if names.contains("output") || !known.all(&names) {
            return None;
        }
        let ctx = known.context();
        let (bound, failed) = bound_context(self.engine, raw, &ctx);
        if !failed.is_empty() {
            return None;
        }
        let ctx =
            TemplateEngine::build_context_with_overlay(&bound.variables, bound.template_metadata());
        self.engine.render_value_with(value, &ctx).ok()
    }

    /// `written`: the entry is as its author wrote it.  Otherwise `carried`
    /// is what earlier renders left.
    fn entry(
        &self,
        spec: &Value,
        written: bool,
        carried: Option<&Carried>,
        p: &ConfigProvenance,
        known: &Known<'_>,
    ) -> Result<(Value, Option<Carried>), Failure> {
        let Some(map) = spec.as_object() else {
            let rendered = self.render(spec)?;
            let carried = finished_spec(&rendered);
            return Ok((rendered, carried));
        };
        let raw = match written {
            true => Some(spec).filter(|spec| may_be_object_store(spec)),
            false => carried.and_then(|c| c.raw.as_ref()),
        };
        let decided = Carry::new();
        let below = match written {
            true => None,
            false => Some(carried.map_or(&decided, |c| &c.children)),
        };
        // What the entry will be; `None` if only running something can tell.
        let verdict = match raw {
            Some(raw) => self.verdict(raw, known),
            None => Some(LateKind::Other),
        };
        let object_store = verdict == Some(LateKind::ObjectStore);
        let undecided = matches!(verdict, None | Some(LateKind::Unknown));
        if let Some(failure) = carried.and_then(|c| c.error.as_ref()) {
            // An earlier render was certain of it.
            return match object_store {
                true => Ok((spec.clone(), carried.cloned())),
                false => Err(failure.without_detail()),
            };
        }

        let kind = map.get("kind").and_then(|kind| self.render(kind).ok());
        let kind = kind.as_ref().and_then(|kind| kind.as_str());
        let sequence = kind == Some(SEQUENCE_KIND);
        let unclaimed = ConfigProvenance::v1();
        let rendered = self.map(
            map,
            below,
            p,
            match literal_kind(spec) {
                Some(SEQUENCE_KIND) => p,
                _ => &unclaimed,
            },
            // Otherwise its "entries" are plain data.
            (sequence || verdict != Some(LateKind::Other)).then(|| self.inside(spec, known)),
        );
        let (value, children) = match rendered {
            Ok(rendered) => rendered,
            Err(failure) if object_store => {
                return Ok((
                    serde_json::json!({ "kind": kind }),
                    Some(Carried {
                        raw: raw.cloned(),
                        error: Some(failure),
                        children: Carry::new(),
                    }),
                ))
            }
            Err(failure) if undecided => return Err(failure.without_detail()),
            Err(failure) => return Err(failure),
        };
        // The entries below that failed are `object_store` tasks, provided
        // that they are entries, and see the variables they were judged by.
        if let (false, false, Some(failure)) = (sequence, object_store, first_failure(&children)) {
            let run = verdict == Some(LateKind::Sequence)
                && raw.is_some_and(|raw| {
                    let mut inside = known.clone();
                    for (key, value) in bindings(raw).into_iter().flatten() {
                        inside.bind(key, self.evaluate(&Value::Null, value, known));
                    }
                    self.failed_are_object_store(raw, &children, inside)
                });
            if !run {
                return Err(failure.without_detail());
            }
        }
        let raw = raw.filter(|_| match verdict {
            Some(LateKind::Other) => false,
            Some(LateKind::Sequence) => !sequence,
            _ => true,
        });
        let children = match raw.is_some() || sequence {
            true => children,
            false => Carry::new(),
        };
        let carried = (raw.is_some() || !children.is_empty()).then(|| Carried {
            raw: raw.cloned(),
            error: None,
            children,
        });
        Ok((value, carried))
    }

    /// What is known where the pipeline of the entry `spec` starts, if it runs
    /// in the form that this render gives it.
    fn inside<'k>(&self, spec: &Value, known: &Known<'k>) -> Known<'k> {
        let mut inside = known.clone();
        let input = spec.get("input").or_else(|| spec.get("args"));
        match input.map(|input| self.render(input)) {
            Some(Ok(Value::Object(input))) => {
                for (key, value) in &input {
                    inside.bind(key, literal(value));
                }
            }
            Some(Ok(other)) => inside.nothing |= is_template_text(&other),
            Some(Err(_)) => inside.nothing = true,
            None => {}
        }
        inside
    }

    /// `spec` is the unrendered form of a sequence that will run in this form,
    /// although its rendered `kind` is another one.  Whether all entries with a
    /// failure in `carry` are `object_store` tasks then, too.  The sequence
    /// will render its entries again, with other variables, so only a `set:`
    /// without any template is known.
    fn failed_are_object_store(&self, spec: &Value, carry: &Carry, mut known: Known<'_>) -> bool {
        let entries = spec
            .as_object()
            .and_then(|map| map[pipeline_key(map)?].as_array());
        let Some(entries) = entries else {
            return false;
        };
        let effects = entries
            .iter()
            .map(|entry| {
                let mut effects = Effects {
                    opaque: is_template_text(entry),
                    ..Effects::default()
                };
                for (label, spec) in entry.as_object().into_iter().flatten() {
                    effects.names.insert(label.clone());
                    effects.opaque |= is_template_text(spec);
                    effects.add_spec(spec.get("set"), spec.get("spec"));
                }
                effects
            })
            .collect();
        let labels: Vec<_> = entries.iter().map(first_label).collect();
        let flow = Flow::new(effects, &labels, &mut known);
        for (index, entry) in entries.iter().enumerate() {
            flow.before(index, &mut known);
            for (label, spec) in entry.as_object().into_iter().flatten() {
                let carried = carry.get(&(index, label.clone()));
                if let Some(carried) = carried.filter(|c| first_failure_of(c).is_some()) {
                    let certain = match self.verdict(spec, &known) {
                        Some(LateKind::ObjectStore) => true,
                        Some(LateKind::Sequence) if carried.error.is_none() => {
                            let mut inside = known.clone();
                            for (key, value) in bindings(spec).into_iter().flatten() {
                                inside.bind(key, literal(value));
                            }
                            self.failed_are_object_store(spec, &carried.children, inside)
                        }
                        _ => false,
                    };
                    if !certain {
                        return false;
                    }
                }
                let set = spec.get("set").and_then(Value::as_object);
                let sets = set
                    .into_iter()
                    .flatten()
                    .map(|(key, value)| (key.clone(), literal(value)))
                    .collect();
                flow.after(index, label, sets, &mut known);
            }
        }
        true
    }

    /// What the unrendered entry `raw` will be when it is dispatched, or
    /// `None` if that depends on something that is not known.
    fn verdict(&self, raw: &Value, known: &Known<'_>) -> Option<LateKind> {
        let kind = raw.get("kind").unwrap_or(&Value::Null);
        if !is_template_text(kind) {
            return Some(late_kind(self.engine, raw, known.base));
        }
        known
            .all(&self.names(raw, kind))
            .then(|| late_kind(self.engine, raw, &known.context()))
    }

    /// The variables that the templates in `value`, a field of the unrendered
    /// entry `raw`, depend on, directly or through the entry's bindings.
    fn names(&self, raw: &Value, value: &Value) -> HashSet<String> {
        let mut direct = HashSet::new();
        self.collect_names(value, &mut direct);
        let input = bindings(raw);
        let mut names = HashSet::new();
        for name in direct {
            match input.and_then(|input| input.get(&name)) {
                Some(value) => self.collect_names(value, &mut names),
                None => {
                    names.insert(name);
                }
            }
        }
        names
    }

    fn collect_names(&self, value: &Value, names: &mut HashSet<String>) {
        match value {
            Value::String(s) if TemplateEngine::is_template(s) => {
                names.extend(self.engine.variable_names(s));
            }
            Value::Object(map) => map.values().for_each(|v| self.collect_names(v, names)),
            Value::Array(items) => items.iter().for_each(|v| self.collect_names(v, names)),
            _ => {}
        }
    }
}

/// The value itself if no render changes it.
fn literal(value: &Value) -> Option<Value> {
    (!has_template(value)).then(|| value.clone())
}

/// The label by which a jump finds an entry.
fn first_label(entry: &Value) -> Option<&str> {
    entry.as_object()?.keys().next().map(String::as_str)
}

/// The carry of a pipeline that a template produced, such as
/// `tasks: "{{ built }}"`.  Its strings are results already, so in the
/// unrendered form of an entry they are quoted (see [`quote_spec`]).
fn finished_pipeline(pipeline: &Value) -> Carry {
    let mut carry = Carry::new();
    for (index, entry) in pipeline.as_array().into_iter().flatten().enumerate() {
        finished_entry(index, entry, &mut carry);
    }
    carry
}

fn finished_entry(index: usize, entry: &Value, carry: &mut Carry) {
    for (label, spec) in entry.as_object().into_iter().flatten() {
        carry.extend(finished_spec(spec).map(|c| ((index, label.clone()), c)));
    }
}

fn finished_spec(spec: &Value) -> Option<Carried> {
    let map = spec.as_object()?;
    let raw = may_be_object_store(spec).then(|| {
        let mut raw = spec.clone();
        quote_spec(&mut raw);
        raw
    });
    let children = match raw.is_some() || literal_kind(spec) == Some(SEQUENCE_KIND) {
        true => pipeline_key(map).map(|key| finished_pipeline(&map[key])),
        false => None,
    }
    .unwrap_or_default();
    (raw.is_some() || !children.is_empty()).then_some(Carried {
        raw,
        error: None,
        children,
    })
}

/// Replace each string that looks like a template by a template for exactly
/// that text, so that the one render still to come restores it instead of
/// evaluating it.  `set` and `spec` belong to the sequence, and a templated
/// `kind` stays one for the dispatch to resolve.  It may name a sequence, so a
/// pipeline is quoted entry by entry.
fn quote_spec(spec: &mut Value) {
    let quote = may_be_object_store(spec);
    let sequence = literal_kind(spec)
        .is_some_and(|kind| kind == SEQUENCE_KIND || TemplateEngine::is_template(kind));
    let Some(map) = spec.as_object_mut() else {
        return;
    };
    let pipeline = if sequence { pipeline_key(map) } else { None };
    for (key, value) in map {
        match key.as_str() {
            "kind" | "set" | "spec" => {}
            key if Some(key) == pipeline => {
                for entry in value.as_array_mut().into_iter().flatten() {
                    for (_, spec) in entry.as_object_mut().into_iter().flatten() {
                        quote_spec(spec);
                    }
                }
            }
            _ if quote => quote_templates(value),
            _ => {}
        }
    }
}

fn quote_templates(value: &mut Value) {
    match value {
        Value::String(s) if TemplateEngine::is_template(s) => {
            // A JSON string is also a MiniJinja string literal.
            let literal = Value::from(s.as_str()).to_string();
            *s = format!("{{{{ {literal} }}}}");
        }
        Value::Object(map) => map.values_mut().for_each(quote_templates),
        Value::Array(items) => items.iter_mut().for_each(quote_templates),
        _ => {}
    }
}

/// A pipeline with only the entry `label` at `index`, for the handshake's
/// checks of an entry whose `kind` was not known when they ran.
pub(super) fn alone(index: usize, label: &str, spec: &Value) -> Value {
    let mut entries = vec![Value::Null; index];
    entries.push(Value::Object(Map::from_iter([(
        label.to_string(),
        spec.clone(),
    )])));
    Value::Array(entries)
}
