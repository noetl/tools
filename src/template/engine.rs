//! Template engine implementation using minijinja.
//!
//! ## `.result` accessor proxy (cross-runtime template compatibility)
//!
//! NoETL playbooks address prior-step outputs with the convention
//! `{{ step_name.result.<field> }}`.  The Python renderer
//! (`noetl/core/dsl/render.py`) implements `.result` as a fall-through
//! proxy: if the step dict does not have an explicit `result` key,
//! `step.result.X` is rewritten to `step.X`.
//!
//! Without that proxy on the Rust side, playbooks written against the
//! Python worker break when the same step lands on the Rust worker —
//! the engine reports `undefined value` because minijinja's default
//! map lookup has no fall-through.
//!
//! `StepResultProxy` wraps `serde_json::Value::Object` entries with a
//! custom [`Object`] implementation that intercepts `.result` lookups
//! and aliases them back to the underlying map.  Nested map values are
//! wrapped recursively so the proxy applies at every depth.

use minijinja::value::{Enumerator, Object, Value};
use minijinja::{Environment, UndefinedBehavior};
use std::collections::HashMap;
use std::sync::Arc;

use crate::context::ExecutionContext;
use crate::error::ToolError;

/// Template engine with Jinja2-compatible syntax.
pub struct TemplateEngine {
    env: Environment<'static>,
}

impl TemplateEngine {
    /// Create a new template engine with custom filters.
    pub fn new() -> Self {
        let mut env = Environment::new();

        // Match the server's permissive undefined-variable behavior.
        // The server uses `Chainable` so `{{ iter.item }}` returns
        // undefined (rather than throwing) when `iter` is absent or
        // when an intermediate attribute is undefined.  Without this
        // the tools-side default (`Lenient`) throws "undefined value"
        // on attribute access of undefined variables — a mismatch
        // that breaks pipeline template rendering.
        env.set_undefined_behavior(UndefinedBehavior::Chainable);

        // Register custom filters
        env.add_filter("int", filter_int);
        env.add_filter("float", filter_float);
        env.add_filter("default", filter_default);
        env.add_filter("d", filter_default); // alias
        env.add_filter("tojson", filter_tojson);
        env.add_filter("fromjson", filter_fromjson);
        env.add_filter("length", filter_length);
        env.add_filter("len", filter_length); // alias
        env.add_filter("upper", filter_upper);
        env.add_filter("lower", filter_lower);
        env.add_filter("trim", filter_trim);
        env.add_filter("replace", filter_replace);
        env.add_filter("split", filter_split);
        env.add_filter("join", filter_join);
        env.add_filter("first", filter_first);
        env.add_filter("last", filter_last);
        env.add_filter("b64encode", filter_b64encode);
        env.add_filter("b64decode", filter_b64decode);

        Self { env }
    }

    /// Render a template string with the given context.
    pub fn render(
        &self,
        template: &str,
        context: &HashMap<String, serde_json::Value>,
    ) -> Result<String, ToolError> {
        // Convert context to minijinja Value (deep-clones the JSON +
        // wraps every map in a `StepResultProxy`).  This is the
        // dominant per-render cost when the context carries large
        // accumulated payloads, so callers that render many values
        // against the same context should prefer [`build_context`] +
        // [`render_with`] to pay it once (noetl/ai-meta#127).
        let ctx = context_to_value(context);
        self.render_with(template, &ctx)
    }

    /// Build the proxied minijinja [`Value`] for a context once, so it
    /// can be reused across many [`render_with`] / [`render_value_with`]
    /// calls without re-cloning + re-proxying the whole context each
    /// time.  Cloning the returned `Value` is cheap — minijinja's
    /// `Value` is `Arc`-backed for compound types, so a clone is a
    /// refcount bump, not a deep copy (noetl/ai-meta#127).
    pub fn build_context(context: &HashMap<String, serde_json::Value>) -> Value {
        context_to_value(context)
    }

    /// Build a proxied minijinja [`Value`] directly from borrowed
    /// `variables` plus `overlay` entries that take precedence over a
    /// variable of the same name — mirroring the metadata-wins
    /// semantics of [`ExecutionContext::to_template_context`].
    ///
    /// This lets a hot loop avoid the intermediate
    /// `to_template_context()` `HashMap` deep-clone: the variables are
    /// cloned straight into minijinja `Value`s (the one unavoidable
    /// clone), and small per-iteration overlays (`output`, `_attempt`,
    /// execution metadata) are layered on without rebuilding the base
    /// map (noetl/ai-meta#127).
    pub fn build_context_with_overlay<'a, I>(
        variables: &HashMap<String, serde_json::Value>,
        overlay: I,
    ) -> Value
    where
        I: IntoIterator<Item = (&'a str, serde_json::Value)>,
    {
        let mut map: std::collections::BTreeMap<String, Value> = variables
            .iter()
            .map(|(k, v)| (k.clone(), json_to_proxied_value(v.clone())))
            .collect();
        for (k, v) in overlay {
            map.insert(k.to_string(), json_to_proxied_value(v));
        }
        Value::from(map)
    }

    /// Render a template string against a pre-built proxied context
    /// [`Value`] (see [`build_context`]).  Cloning the `Value` per
    /// render is cheap (`Arc` bump).
    pub fn render_with(&self, template: &str, ctx: &Value) -> Result<String, ToolError> {
        let tmpl = self.env.template_from_str(template)?;
        tmpl.render(ctx.clone())
            .map_err(|e| ToolError::Template(e.to_string()))
    }

    /// Render a template with an ExecutionContext.
    pub fn render_with_context(
        &self,
        template: &str,
        ctx: &ExecutionContext,
    ) -> Result<String, ToolError> {
        self.render(template, &ctx.to_template_context())
    }

    /// Check if a string contains template syntax.
    pub fn is_template(s: &str) -> bool {
        s.contains("{{") || s.contains("{%")
    }

    /// Render a value that might be a template.
    ///
    /// If the value is a string containing template syntax, render it.
    /// Otherwise, return the JSON representation.
    pub fn render_value(
        &self,
        value: &serde_json::Value,
        context: &HashMap<String, serde_json::Value>,
    ) -> Result<serde_json::Value, ToolError> {
        // Build the proxied minijinja context ONCE and reuse it across
        // every nested templated field, instead of rebuilding it inside
        // each `render()` call.  For a config object with K templated
        // fields this turns K full context deep-clones into one
        // (noetl/ai-meta#127).
        let ctx = context_to_value(context);
        self.render_value_with(value, &ctx)
    }

    /// Render a value tree against a pre-built proxied context
    /// [`Value`] (see [`build_context`] / [`build_context_with_overlay`]).
    ///
    /// Behaviourally identical to [`render_value`]; the only difference
    /// is that the caller supplies the already-converted context so the
    /// proxied `Value` is built once and shared across the whole tree
    /// — the lever behind noetl/ai-meta#127's per-sub-task CPU cut.
    pub fn render_value_with(
        &self,
        value: &serde_json::Value,
        ctx: &Value,
    ) -> Result<serde_json::Value, ToolError> {
        match value {
            serde_json::Value::String(s) if Self::is_template(s) => {
                // A template that is exactly one `{{ expr }}` is that
                // expression's value, not a parse of its text. Parsing
                // the text turned a digits-only string into a number
                // (noetl/tools#131) and, on the `| tojson` retry below,
                // an undefined value into JSON null (noetl/tools#130).
                // `| tojson` is the exception: the author asked for JSON
                // text, and callers parse that text back into a value.
                match single_interpolation(s) {
                    Some(expr) if !expr_applies_tojson(expr) => {
                        self.render_typed_expression(expr, ctx)
                    }
                    _ => self.render_interpolated_text(s, ctx),
                }
            }
            serde_json::Value::Object(obj) => {
                let mut result = serde_json::Map::new();
                for (k, v) in obj {
                    result.insert(k.clone(), self.render_value_with(v, ctx)?);
                }
                Ok(serde_json::Value::Object(result))
            }
            serde_json::Value::Array(arr) => {
                let result: Result<Vec<_>, _> =
                    arr.iter().map(|v| self.render_value_with(v, ctx)).collect();
                Ok(serde_json::Value::Array(result?))
            }
            _ => Ok(value.clone()),
        }
    }

    /// The top-level variables `template` can look up.  Empty if it does not
    /// compile (it then never renders).
    pub(crate) fn variable_names(&self, template: &str) -> std::collections::HashSet<String> {
        self.env
            .template_from_str(template)
            .map(|t| t.undeclared_variables(false))
            .unwrap_or_default()
    }

    /// Render `template` without ever re-reading its text as JSON.
    ///
    /// A string that is exactly one `{{ expr }}` (nothing around it, not even
    /// whitespace) keeps the type of the expression.  Anything else,
    /// including `{{ expr | tojson }}`, is text: `007`, `true` and
    /// `{"x": 1}` stay strings, and surrounding spaces and a trailing newline
    /// (which MiniJinja drops by default) are kept.
    pub fn render_text_with(
        &self,
        template: &str,
        ctx: &Value,
    ) -> Result<serde_json::Value, ToolError> {
        if !Self::is_template(template) {
            return Ok(serde_json::json!(template));
        }
        if let Some(expr) = lone_expression(template) {
            if !expr_applies_tojson(expr) {
                return self.render_typed_expression(expr, ctx);
            }
        }
        if !template.ends_with('\n') {
            return Ok(serde_json::json!(self.render_with(template, ctx)?));
        }
        let mut env = self.env.clone();
        env.set_keep_trailing_newline(true);
        let rendered = env.template_from_str(template)?.render(ctx.clone())?;
        Ok(serde_json::json!(rendered))
    }

    /// [`render_text_with`](Self::render_text_with) for every string of a
    /// value tree.  Map keys are not templates.
    pub fn render_text_tree_with(
        &self,
        value: &serde_json::Value,
        ctx: &Value,
    ) -> Result<serde_json::Value, ToolError> {
        match value {
            serde_json::Value::String(s) => self.render_text_with(s, ctx),
            serde_json::Value::Object(map) => map
                .iter()
                .map(|(k, v)| Ok((k.clone(), self.render_text_tree_with(v, ctx)?)))
                .collect::<Result<serde_json::Map<_, _>, ToolError>>()
                .map(serde_json::Value::Object),
            serde_json::Value::Array(items) => items
                .iter()
                .map(|v| self.render_text_tree_with(v, ctx))
                .collect::<Result<Vec<_>, ToolError>>()
                .map(serde_json::Value::Array),
            other => Ok(other.clone()),
        }
    }

    /// Evaluate one expression and keep the type it has in the context.
    ///
    /// Undefined (a missing name or attribute — minijinja's chainable
    /// undefined, not an explicit null) renders as `""`, matching Jinja
    /// and the Python runtime. An explicit null stays null. Numbers,
    /// bools, objects and arrays stay themselves, and a string stays a
    /// string even when its text is valid JSON.
    fn render_typed_expression(
        &self,
        expr_src: &str,
        ctx: &Value,
    ) -> Result<serde_json::Value, ToolError> {
        let expr = self.env.compile_expression(expr_src)?;
        // `eval` round-trips a minijinja `Value` (see `from_serialize`),
        // so the `StepResultProxy` on `ctx` survives.
        let value = expr.eval(ctx.clone())?;
        if value.is_undefined() {
            return Ok(serde_json::Value::String(String::new()));
        }
        // Same conversion as the `tojson` filter. A value minijinja can
        // hold but JSON cannot (for example a NaN) becomes null, which
        // is what `| tojson` already produced.
        Ok(serde_json::to_value(&value).unwrap_or(serde_json::Value::Null))
    }

    /// Render a template that is not a single typed expression.
    ///
    /// Text that expands to JSON — `{"name": "{{ name }}"}`, or an
    /// explicit `{{ expr | tojson }}` — is parsed, so those callers
    /// still receive objects. Anything else is the rendered string.
    fn render_interpolated_text(
        &self,
        template: &str,
        ctx: &Value,
    ) -> Result<serde_json::Value, ToolError> {
        let rendered = self.render_with(template, ctx)?;
        if let Ok(val) = serde_json::from_str::<serde_json::Value>(&rendered) {
            return Ok(val);
        }
        // A single `{{ expr | tojson }}` whose rendered text was not
        // valid JSON (minijinja's own rendering of dicts and lists is
        // Python repr, so a filter in front of `tojson` can still
        // produce that). Retry with `| tojson` appended. Bare
        // `{{ output.data }}` never reaches here; `render_typed_expression`
        // evaluates it, so `set:` blocks keep receiving an object.
        let trimmed = template.trim();
        if trimmed.starts_with("{{")
            && trimmed.ends_with("}}")
            && trimmed.matches("{{").count() == 1
        {
            let inner = &trimmed[2..trimmed.len() - 2];
            // Skip when the author already wrote `|tojson` with no
            // space; the spaced form is caught by the parse above
            // when the filter's output is valid JSON.
            if !inner.contains("|tojson") {
                let json_tmpl = format!("{{{{ {} | tojson }}}}", inner.trim());
                if let Ok(json_rendered) = self.render_with(&json_tmpl, ctx) {
                    if let Ok(val) = serde_json::from_str::<serde_json::Value>(&json_rendered) {
                        return Ok(val);
                    }
                }
            }
        }
        Ok(serde_json::json!(rendered))
    }
}

/// Inner expression when `template` is exactly one `{{ expr }}`,
/// ignoring whitespace around the braces. `None` for literal text,
/// `{% %}` blocks, and any template with more than one interpolation.
fn single_interpolation(template: &str) -> Option<&str> {
    let trimmed = template.trim();
    if trimmed.starts_with("{{") && trimmed.ends_with("}}") && trimmed.matches("{{").count() == 1 {
        Some(trimmed[2..trimmed.len() - 2].trim())
    } else {
        None
    }
}

/// Inner expression when `template` is one `{{ expr }}` and nothing else.
///
/// Stricter than [`single_interpolation`]: surrounding whitespace is text,
/// whitespace-control markers are stripped, and the closing braces must be
/// the first unnested, unquoted `}}`.  A stray `}}` inside the source would
/// make MiniJinja's `compile_expression` panic, so such text is left to the
/// template lexer.
fn lone_expression(template: &str) -> Option<&str> {
    let inner = template.strip_prefix("{{")?.strip_suffix("}}")?;
    let inner = inner.strip_prefix(['-', '+']).unwrap_or(inner);
    let inner = inner.strip_suffix(['-', '+']).unwrap_or(inner);
    let mut depth = 0i32;
    let mut quote: Option<char> = None;
    let mut chars = inner.chars().peekable();
    while let Some(c) = chars.next() {
        match (quote, c) {
            (Some(_), '\\') => {
                chars.next();
            }
            (Some(q), _) if c == q => quote = None,
            (Some(_), _) => {}
            (None, '\'' | '"') => quote = Some(c),
            (None, '(' | '[' | '{') => depth += 1,
            (None, ')' | ']' | '}') => {
                depth -= 1;
                if depth < 0 {
                    return None;
                }
            }
            (None, _) => {}
        }
    }
    (quote.is_none() && depth == 0).then(|| inner.trim())
}

/// Whether `expr` applies the `tojson` filter (whitespace around `|`
/// optional). A `|` inside a string literal is not a filter.
fn expr_applies_tojson(expr: &str) -> bool {
    let mut rest = expr;
    let mut quote: Option<char> = None;
    while let Some(c) = rest.chars().next() {
        let c_len = c.len_utf8();
        if let Some(q) = quote {
            if c == '\\' {
                let after = &rest[c_len..];
                let skip = after.chars().next().map(char::len_utf8).unwrap_or(0);
                rest = &after[skip..];
                continue;
            }
            if c == q {
                quote = None;
            }
            rest = &rest[c_len..];
            continue;
        }
        if c == '\'' || c == '"' {
            quote = Some(c);
            rest = &rest[c_len..];
            continue;
        }
        if c == '|' {
            rest = rest[c_len..].trim_start();
            if let Some(after) = rest.strip_prefix("tojson") {
                let boundary = after
                    .chars()
                    .next()
                    .map(|n| !n.is_ascii_alphanumeric() && n != '_')
                    .unwrap_or(true);
                if boundary {
                    return true;
                }
            }
            continue;
        }
        rest = &rest[c_len..];
    }
    false
}

impl Default for TemplateEngine {
    fn default() -> Self {
        Self::new()
    }
}

/// Convert a HashMap context to minijinja Value.
///
/// Top-level map entries are wrapped with [`StepResultProxy`] so the
/// `.result` accessor (cross-runtime compatibility with the Python
/// renderer's `StepResultProxy`) works at any depth.
fn context_to_value(context: &HashMap<String, serde_json::Value>) -> Value {
    let map: std::collections::BTreeMap<String, Value> = context
        .iter()
        .map(|(k, v)| (k.clone(), json_to_proxied_value(v.clone())))
        .collect();
    Value::from(map)
}

/// Convert a `serde_json::Value` to a minijinja [`Value`], wrapping
/// map-shaped values with [`StepResultProxy`] so `.result` lookups
/// fall through to the underlying map.
fn json_to_proxied_value(v: serde_json::Value) -> Value {
    match v {
        serde_json::Value::Object(_) => Value::from_object(StepResultProxy(v)),
        _ => Value::from_serialize(&v),
    }
}

/// Wraps a `serde_json::Value::Object` to provide cross-runtime
/// `.result` accessor semantics.
///
/// `step.result.X` resolves to `step.X` when the underlying map does
/// not have an explicit `result` key.  This matches the Python
/// renderer's [`StepResultProxy`](https://github.com/noetl/noetl/blob/main/noetl/core/dsl/render.py)
/// fall-through, so playbooks that work against the Python worker
/// also work against the Rust worker.
#[derive(Debug)]
struct StepResultProxy(serde_json::Value);

impl Object for StepResultProxy {
    fn get_value(self: &Arc<Self>, key: &Value) -> Option<Value> {
        let key_str = key.as_str()?;
        let serde_json::Value::Object(map) = &self.0 else {
            return None;
        };

        // Explicit key wins (matches Python: real `result` key takes
        // precedence over the fall-through alias).
        if let Some(found) = map.get(key_str) {
            return Some(json_to_proxied_value(found.clone()));
        }

        // Fall-through: `.result` aliases to self.  We wrap a fresh
        // proxy around the same underlying value so further chained
        // accesses (`step.result.foo`, `step.result.result.foo`) also
        // resolve.
        if key_str == "result" {
            return Some(Value::from_object(StepResultProxy(self.0.clone())));
        }

        None
    }

    fn enumerate(self: &Arc<Self>) -> Enumerator {
        let serde_json::Value::Object(map) = &self.0 else {
            return Enumerator::Empty;
        };
        let keys: Vec<Value> = map.keys().map(|k| Value::from(k.as_str())).collect();
        Enumerator::Iter(Box::new(keys.into_iter()))
    }
}

// Custom filters

fn filter_int(value: Value) -> Result<Value, minijinja::Error> {
    // Try to convert to i64 via string parsing
    let s = value.to_string();
    // First try parsing as integer directly
    if let Ok(n) = s.parse::<i64>() {
        return Ok(Value::from(n));
    }
    // Then try parsing as float and truncating
    if let Ok(f) = s.parse::<f64>() {
        return Ok(Value::from(f as i64));
    }
    Ok(Value::from(0i64))
}

fn filter_float(value: Value) -> Result<Value, minijinja::Error> {
    // Try to convert to f64 via string parsing
    let s = value.to_string();
    if let Ok(f) = s.parse::<f64>() {
        return Ok(Value::from(f));
    }
    // Try parsing as integer and converting
    if let Ok(n) = s.parse::<i64>() {
        return Ok(Value::from(n as f64));
    }
    Ok(Value::from(0.0f64))
}

fn filter_default(value: Value, default: Option<Value>) -> Value {
    if value.is_undefined() || value.is_none() {
        default.unwrap_or_else(|| Value::from(""))
    } else {
        value
    }
}

fn filter_tojson(value: Value) -> Result<String, minijinja::Error> {
    Ok(serde_json::to_string(&value).unwrap_or_else(|_| "null".to_string()))
}

fn filter_fromjson(value: Value) -> Result<Value, minijinja::Error> {
    let s = value.to_string();
    let json: serde_json::Value = serde_json::from_str(&s).unwrap_or(serde_json::Value::Null);
    Ok(Value::from_serialize(&json))
}

fn filter_length(value: Value) -> Result<Value, minijinja::Error> {
    match value.kind() {
        minijinja::value::ValueKind::String => Ok(Value::from(value.to_string().len())),
        minijinja::value::ValueKind::Seq => Ok(Value::from(value.len().unwrap_or(0))),
        minijinja::value::ValueKind::Map => Ok(Value::from(value.len().unwrap_or(0))),
        _ => Ok(Value::from(0)),
    }
}

fn filter_upper(value: Value) -> String {
    value.to_string().to_uppercase()
}

fn filter_lower(value: Value) -> String {
    value.to_string().to_lowercase()
}

fn filter_trim(value: Value) -> String {
    value.to_string().trim().to_string()
}

fn filter_replace(value: Value, old: String, new: String) -> String {
    value.to_string().replace(&old, &new)
}

fn filter_split(value: Value, sep: String) -> Vec<String> {
    value
        .to_string()
        .split(&sep)
        .map(|s| s.to_string())
        .collect()
}

fn filter_join(value: Value, sep: Option<String>) -> Result<String, minijinja::Error> {
    let sep = sep.unwrap_or_default();
    if let Some(len) = value.len() {
        let items: Vec<String> = (0..len)
            .filter_map(|i| value.get_item(&Value::from(i)).ok())
            .map(|v| v.to_string())
            .collect();
        Ok(items.join(&sep))
    } else {
        Ok(value.to_string())
    }
}

fn filter_first(value: Value) -> Result<Value, minijinja::Error> {
    if let Some(len) = value.len() {
        if len > 0 {
            return value.get_item(&Value::from(0));
        }
    }
    Ok(Value::UNDEFINED)
}

fn filter_last(value: Value) -> Result<Value, minijinja::Error> {
    if let Some(len) = value.len() {
        if len > 0 {
            return value.get_item(&Value::from(len - 1));
        }
    }
    Ok(Value::UNDEFINED)
}

fn filter_b64encode(value: Value) -> String {
    use base64::{engine::general_purpose::STANDARD, Engine};
    STANDARD.encode(value.to_string().as_bytes())
}

fn filter_b64decode(value: Value) -> Result<String, minijinja::Error> {
    use base64::{engine::general_purpose::STANDARD, Engine};
    let decoded = STANDARD.decode(value.to_string().as_bytes()).map_err(|e| {
        minijinja::Error::new(minijinja::ErrorKind::InvalidOperation, e.to_string())
    })?;
    String::from_utf8(decoded)
        .map_err(|e| minijinja::Error::new(minijinja::ErrorKind::InvalidOperation, e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_simple_template() {
        let engine = TemplateEngine::new();
        let mut ctx = HashMap::new();
        ctx.insert("name".to_string(), serde_json::json!("World"));

        let result = engine.render("Hello, {{ name }}!", &ctx).unwrap();
        assert_eq!(result, "Hello, World!");
    }

    #[test]
    fn render_text_keeps_text_and_lone_expression_types() {
        let engine = TemplateEngine::new();
        let vars: HashMap<String, serde_json::Value> = [
            ("num", serde_json::json!("007")),
            ("n", serde_json::json!(7)),
            ("yes", serde_json::json!("true")),
            ("obj", serde_json::json!({"a": [1, null]})),
            ("json", serde_json::json!("{\"x\":1}")),
            ("brace", serde_json::json!("a{{ n }}b")),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect();
        let ctx = TemplateEngine::build_context(&vars);
        for (template, want) in [
            ("plain\n", serde_json::json!("plain\n")),
            ("{{ num }}", serde_json::json!("007")),
            ("{{ n }}", serde_json::json!(7)),
            ("{{- n -}}", serde_json::json!(7)),
            ("{{ obj }}", serde_json::json!({"a": [1, null]})),
            ("{{ {'a': {'b': n}} }}", serde_json::json!({"a": {"b": 7}})),
            ("{{ nope.deeper }}", serde_json::json!("")),
            ("{{ brace }}", serde_json::json!("a{{ n }}b")),
            ("{{ obj | tojson }}", serde_json::json!("{\"a\":[1,null]}")),
            ("00{{ n }}", serde_json::json!("007")),
            ("{{ yes }}{{ nope }}", serde_json::json!("true")),
            ("{{ json }}{{ nope }}", serde_json::json!("{\"x\":1}")),
            (" {{ n }} ", serde_json::json!(" 7 ")),
            ("{{ n }}\n", serde_json::json!("7\n")),
            ("{{ n }} }}", serde_json::json!("7 }}")),
            ("{% raw %}{{ n }}{% endraw %}", serde_json::json!("{{ n }}")),
            // The noetl CLI's escape of an already rendered `{{ n }}`.
            ("{{ '{' }}{ n {{ '}' }}}", serde_json::json!("{{ n }}")),
        ] {
            assert_eq!(
                engine.render_text_with(template, &ctx).unwrap(),
                want,
                "{template:?}"
            );
        }
        assert!(engine.render_text_with("{{ n | nofilter }}", &ctx).is_err());
        assert_eq!(
            engine
                .render_text_tree_with(&serde_json::json!({"{{ n }}": ["{{ n }}", 1]}), &ctx)
                .unwrap(),
            serde_json::json!({"{{ n }}": [7, 1]})
        );
    }

    #[test]
    fn test_filter_int() {
        let engine = TemplateEngine::new();
        let mut ctx = HashMap::new();
        ctx.insert("val".to_string(), serde_json::json!("42"));

        let result = engine.render("{{ val | int }}", &ctx).unwrap();
        assert_eq!(result, "42");
    }

    #[test]
    fn test_filter_float() {
        let engine = TemplateEngine::new();
        let mut ctx = HashMap::new();
        ctx.insert("val".to_string(), serde_json::json!("3.14"));

        let result = engine.render("{{ val | float }}", &ctx).unwrap();
        assert_eq!(result, "3.14");
    }

    #[test]
    fn test_filter_default() {
        let engine = TemplateEngine::new();
        let ctx = HashMap::new();

        let result = engine
            .render("{{ missing | default('fallback') }}", &ctx)
            .unwrap();
        assert_eq!(result, "fallback");
    }

    #[test]
    fn test_filter_length() {
        let engine = TemplateEngine::new();
        let mut ctx = HashMap::new();
        ctx.insert("items".to_string(), serde_json::json!(["a", "b", "c"]));

        let result = engine.render("{{ items | length }}", &ctx).unwrap();
        assert_eq!(result, "3");
    }

    #[test]
    fn test_filter_upper_lower() {
        let engine = TemplateEngine::new();
        let mut ctx = HashMap::new();
        ctx.insert("text".to_string(), serde_json::json!("Hello"));

        let result = engine.render("{{ text | upper }}", &ctx).unwrap();
        assert_eq!(result, "HELLO");

        let result = engine.render("{{ text | lower }}", &ctx).unwrap();
        assert_eq!(result, "hello");
    }

    #[test]
    fn test_filter_trim() {
        let engine = TemplateEngine::new();
        let mut ctx = HashMap::new();
        ctx.insert("text".to_string(), serde_json::json!("  hello  "));

        let result = engine.render("{{ text | trim }}", &ctx).unwrap();
        assert_eq!(result, "hello");
    }

    #[test]
    fn test_filter_replace() {
        let engine = TemplateEngine::new();
        let mut ctx = HashMap::new();
        ctx.insert("text".to_string(), serde_json::json!("hello world"));

        let result = engine
            .render("{{ text | replace('world', 'rust') }}", &ctx)
            .unwrap();
        assert_eq!(result, "hello rust");
    }

    #[test]
    fn test_filter_split_join() {
        let engine = TemplateEngine::new();
        let mut ctx = HashMap::new();
        ctx.insert("text".to_string(), serde_json::json!("a,b,c"));

        let result = engine
            .render("{{ text | split(',') | join('-') }}", &ctx)
            .unwrap();
        assert_eq!(result, "a-b-c");
    }

    #[test]
    fn test_filter_first_last() {
        let engine = TemplateEngine::new();
        let mut ctx = HashMap::new();
        ctx.insert(
            "items".to_string(),
            serde_json::json!(["first", "middle", "last"]),
        );

        let result = engine.render("{{ items | first }}", &ctx).unwrap();
        assert_eq!(result, "first");

        let result = engine.render("{{ items | last }}", &ctx).unwrap();
        assert_eq!(result, "last");
    }

    #[test]
    fn test_filter_b64() {
        let engine = TemplateEngine::new();
        let mut ctx = HashMap::new();
        ctx.insert("text".to_string(), serde_json::json!("hello"));

        let result = engine.render("{{ text | b64encode }}", &ctx).unwrap();
        assert_eq!(result, "aGVsbG8=");

        ctx.insert("encoded".to_string(), serde_json::json!("aGVsbG8="));
        let result = engine.render("{{ encoded | b64decode }}", &ctx).unwrap();
        assert_eq!(result, "hello");
    }

    #[test]
    fn test_filter_tojson() {
        let engine = TemplateEngine::new();
        let mut ctx = HashMap::new();
        ctx.insert("data".to_string(), serde_json::json!({"key": "value"}));

        let result = engine.render("{{ data | tojson }}", &ctx).unwrap();
        assert!(result.contains("\"key\"") && result.contains("\"value\""));
    }

    #[test]
    fn test_render_value_with_matches_render_value() {
        // noetl/ai-meta#127: render_value_with (shared pre-built
        // context) must produce byte-identical output to render_value
        // (per-call context build) across the value shapes that show up
        // in a task_sequence config — nested objects, arrays, the
        // tojson-retry path for object-valued single expressions, the
        // `.result` proxy fall-through, and plain non-template values.
        let engine = TemplateEngine::new();
        let mut ctx = HashMap::new();
        ctx.insert("name".to_string(), serde_json::json!("World"));
        ctx.insert("n".to_string(), serde_json::json!(7));
        ctx.insert(
            "producer".to_string(),
            serde_json::json!({"reference": {"ref": "noetl://x"}, "rows": [1, 2, 3]}),
        );
        ctx.insert(
            "output".to_string(),
            serde_json::json!({"data": {"counter": 42, "label": "hi"}}),
        );

        let values = vec![
            serde_json::json!("Hello, {{ name }}!"),
            serde_json::json!("{{ output.data }}"), // object → tojson retry
            serde_json::json!("{{ producer.result.reference.ref }}"), // proxy
            serde_json::json!({
                "url": "https://api/{{ name }}/{{ n }}",
                "nested": {"count": "{{ output.data.counter }}"},
                "list": ["{{ n }}", "static", "{{ producer.rows[0] }}"],
                "plain": 99,
            }),
        ];

        let shared = TemplateEngine::build_context(&ctx);
        for v in &values {
            let per_call = engine.render_value(v, &ctx).unwrap();
            let shared_out = engine.render_value_with(v, &shared).unwrap();
            assert_eq!(
                per_call, shared_out,
                "render_value_with must match render_value for {v}"
            );
        }
    }

    #[test]
    fn test_build_context_with_overlay_metadata_wins() {
        // The overlay (execution metadata / output / _attempt) takes
        // precedence over a variable of the same name — preserving the
        // metadata-wins semantics of to_template_context that the hot
        // loop relies on (noetl/ai-meta#127).
        let engine = TemplateEngine::new();
        let mut variables = HashMap::new();
        variables.insert("step".to_string(), serde_json::json!("from_variable"));
        variables.insert("keep".to_string(), serde_json::json!("kept"));

        let ctx = TemplateEngine::build_context_with_overlay(
            &variables,
            vec![("step", serde_json::json!("from_overlay"))],
        );
        assert_eq!(
            engine.render_with("{{ step }}", &ctx).unwrap(),
            "from_overlay",
            "overlay must win over a same-named variable"
        );
        assert_eq!(
            engine.render_with("{{ keep }}", &ctx).unwrap(),
            "kept",
            "non-colliding variables survive"
        );
    }

    #[test]
    fn test_is_template() {
        assert!(TemplateEngine::is_template("Hello {{ name }}"));
        assert!(TemplateEngine::is_template(
            "{% for x in items %}{{ x }}{% endfor %}"
        ));
        assert!(!TemplateEngine::is_template("plain text"));
    }

    #[test]
    fn test_render_value() {
        let engine = TemplateEngine::new();
        let mut ctx = HashMap::new();
        ctx.insert("name".to_string(), serde_json::json!("World"));

        // String template
        let value = serde_json::json!("Hello, {{ name }}!");
        let result = engine.render_value(&value, &ctx).unwrap();
        assert_eq!(result, serde_json::json!("Hello, World!"));

        // Object with template
        let value = serde_json::json!({
            "greeting": "Hello, {{ name }}!",
            "plain": "no template"
        });
        let result = engine.render_value(&value, &ctx).unwrap();
        assert_eq!(result["greeting"], serde_json::json!("Hello, World!"));
        assert_eq!(result["plain"], serde_json::json!("no template"));

        // Non-template value
        let value = serde_json::json!(42);
        let result = engine.render_value(&value, &ctx).unwrap();
        assert_eq!(result, serde_json::json!(42));
    }

    #[test]
    fn test_execution_context_rendering() {
        let engine = TemplateEngine::new();
        let mut ctx = ExecutionContext::new(12345, "step1", "http://localhost");
        ctx.set_variable("input", serde_json::json!("test"));

        let result = engine
            .render_with_context("Execution {{ execution_id }}: {{ input }}", &ctx)
            .unwrap();
        assert_eq!(result, "Execution 12345: test");
    }

    #[test]
    fn test_nested_object() {
        let engine = TemplateEngine::new();
        let mut ctx = HashMap::new();
        ctx.insert(
            "user".to_string(),
            serde_json::json!({"name": "Alice", "age": 30}),
        );

        let result = engine
            .render("{{ user.name }} is {{ user.age }}", &ctx)
            .unwrap();
        assert_eq!(result, "Alice is 30");
    }

    #[test]
    fn test_loop() {
        let engine = TemplateEngine::new();
        let mut ctx = HashMap::new();
        ctx.insert("items".to_string(), serde_json::json!(["a", "b", "c"]));

        let result = engine
            .render("{% for item in items %}{{ item }}{% endfor %}", &ctx)
            .unwrap();
        assert_eq!(result, "abc");
    }

    // ---------------------------------------------------------------
    // `.result` accessor proxy — cross-runtime compatibility with the
    // Python renderer's `StepResultProxy`.  Playbooks address prior-
    // step outputs with `{{ step.result.<field> }}` regardless of
    // whether the next step lands on the Python worker (whose
    // `render_template` proxies `.result` to the step dict itself) or
    // the Rust worker (this engine).  These tests pin the Rust-side
    // proxy semantics.
    // ---------------------------------------------------------------

    #[test]
    fn test_result_proxy_aliases_to_step_dict() {
        // `{{ producer.result.reference.ref }}` resolves to
        // `producer.reference.ref` when no explicit `result` key.
        let engine = TemplateEngine::new();
        let mut ctx = HashMap::new();
        ctx.insert(
            "producer".to_string(),
            serde_json::json!({
                "reference": {"ref": "noetl://execution/1/result/producer/abc"}
            }),
        );
        let out = engine
            .render("{{ producer.result.reference.ref }}", &ctx)
            .unwrap();
        assert_eq!(out, "noetl://execution/1/result/producer/abc");
    }

    #[test]
    fn test_result_proxy_chained_at_depth() {
        // Nested maps are proxied too.  `producer.data.result.rows[0]`
        // works because the inner `data` map is wrapped recursively.
        let engine = TemplateEngine::new();
        let mut ctx = HashMap::new();
        ctx.insert(
            "producer".to_string(),
            serde_json::json!({
                "data": {"row_count": 6000, "first": "user_000001"}
            }),
        );
        let out = engine
            .render("{{ producer.result.data.result.first }}", &ctx)
            .unwrap();
        assert_eq!(out, "user_000001");
    }

    #[test]
    fn test_result_proxy_explicit_key_wins() {
        // Python convention: if the dict has a real `result` key, it
        // takes precedence over the fall-through alias.
        let engine = TemplateEngine::new();
        let mut ctx = HashMap::new();
        ctx.insert(
            "fetch_http".to_string(),
            serde_json::json!({
                "result": "explicit",
                "url": "u",
                "elapsed": 1.23
            }),
        );
        // `.result` returns the literal "explicit" string, not the
        // dict alias.
        let out = engine.render("{{ fetch_http.result }}", &ctx).unwrap();
        assert_eq!(out, "explicit");
    }

    #[test]
    fn test_result_proxy_direct_access_unchanged() {
        // Plain dict access keeps working — `.result` is additive,
        // not replacing.
        let engine = TemplateEngine::new();
        let mut ctx = HashMap::new();
        ctx.insert(
            "producer".to_string(),
            serde_json::json!({
                "reference": {"ref": "noetl://..."}
            }),
        );
        let out = engine.render("{{ producer.reference.ref }}", &ctx).unwrap();
        assert_eq!(out, "noetl://...");
    }

    #[test]
    fn test_result_proxy_missing_key_undefined() {
        // Looking up a missing key (other than `result`) returns
        // undefined, same as the bare map.
        let engine = TemplateEngine::new();
        let mut ctx = HashMap::new();
        ctx.insert(
            "producer".to_string(),
            serde_json::json!({"reference": {"ref": "x"}}),
        );
        // Use `default` filter so we can observe the undefined.
        let out = engine
            .render("{{ producer.nonexistent | default('missing') }}", &ctx)
            .unwrap();
        assert_eq!(out, "missing");
    }

    #[test]
    fn test_conditional() {
        let engine = TemplateEngine::new();
        let mut ctx = HashMap::new();
        ctx.insert("active".to_string(), serde_json::json!(true));

        let result = engine
            .render("{% if active %}yes{% else %}no{% endif %}", &ctx)
            .unwrap();
        assert_eq!(result, "yes");

        ctx.insert("active".to_string(), serde_json::json!(false));
        let result = engine
            .render("{% if active %}yes{% else %}no{% endif %}", &ctx)
            .unwrap();
        assert_eq!(result, "no");
    }

    /// noetl/tools#130. A missing field is undefined. Jinja and the
    /// Python runtime render that as `""`. The `| tojson` retry used
    /// to serialize it as JSON null, and a shell `env:` value then
    /// failed before the command (and its own guard) could run.
    #[test]
    fn test_undefined_single_expr_renders_empty_string() {
        let engine = TemplateEngine::new();
        let mut ctx = HashMap::new();
        ctx.insert(
            "workload".to_string(),
            serde_json::json!({"empty": "", "obj": {"a": 1}}),
        );

        let empty = engine
            .render_value(&serde_json::json!("{{ workload.empty }}"), &ctx)
            .unwrap();
        assert_eq!(empty, serde_json::json!(""));

        let missing = engine
            .render_value(&serde_json::json!("{{ workload.missing }}"), &ctx)
            .unwrap();
        assert_eq!(
            missing,
            serde_json::json!(""),
            "a missing field renders as empty string, not null"
        );

        // The attribute chain from the ehgraph guard: workload has no
        // mcp_resource, so the whole chain is undefined.
        let chain = engine
            .render_value(
                &serde_json::json!("{{ workload.mcp_resource.metadata.name }}"),
                &ctx,
            )
            .unwrap();
        assert_eq!(chain, serde_json::json!(""));

        let with_default = engine
            .render_value(
                &serde_json::json!("{{ workload.missing | default('') }}"),
                &ctx,
            )
            .unwrap();
        assert_eq!(with_default, serde_json::json!(""));

        // An explicit null is a value in the context and stays null.
        // Undefined is the absence of a value.
        ctx.insert("explicit_null".to_string(), serde_json::Value::Null);
        let null = engine
            .render_value(&serde_json::json!("{{ explicit_null }}"), &ctx)
            .unwrap();
        assert!(null.is_null(), "explicit null stays null, got {null}");
    }

    /// noetl/tools#131. The rendered text of a single `{{ expr }}` must
    /// not be parsed as JSON. A digits-only string (and the same for
    /// "true", "null", "1.0") keeps the type it has in the context.
    /// Values that really are numbers, bools, objects or arrays stay
    /// those types.
    #[test]
    fn test_single_expr_preserves_context_type() {
        let engine = TemplateEngine::new();
        let mut ctx = HashMap::new();
        ctx.insert(
            "execution_id".to_string(),
            serde_json::json!("387521147429720064"),
        );
        ctx.insert("flag_text".to_string(), serde_json::json!("true"));
        ctx.insert("null_text".to_string(), serde_json::json!("null"));
        ctx.insert("decimal_text".to_string(), serde_json::json!("1.0"));
        ctx.insert("negative_text".to_string(), serde_json::json!("-1"));
        ctx.insert("json_text".to_string(), serde_json::json!("{\"a\":1}"));
        ctx.insert("list_text".to_string(), serde_json::json!("[1,2]"));
        ctx.insert("replicas".to_string(), serde_json::json!(1));
        ctx.insert("flag".to_string(), serde_json::json!(true));
        ctx.insert("items".to_string(), serde_json::json!(["a", "b"]));
        ctx.insert(
            "obj".to_string(),
            serde_json::json!({"item_name": "item1", "item_value": 100}),
        );

        let id = engine
            .render_value(&serde_json::json!("{{ execution_id }}"), &ctx)
            .unwrap();
        assert_eq!(id, serde_json::json!("387521147429720064"));
        assert!(
            id.is_string(),
            "digits-only string must not become a number"
        );

        // Prefixing makes the rendered text not a JSON token. That
        // already stayed a string; it must keep doing so.
        let prefixed = engine
            .render_value(&serde_json::json!("x-{{ execution_id }}"), &ctx)
            .unwrap();
        assert_eq!(prefixed, serde_json::json!("x-387521147429720064"));

        for (expr, expected) in [
            ("{{ flag_text }}", serde_json::json!("true")),
            ("{{ null_text }}", serde_json::json!("null")),
            ("{{ decimal_text }}", serde_json::json!("1.0")),
            ("{{ negative_text }}", serde_json::json!("-1")),
            ("{{ json_text }}", serde_json::json!("{\"a\":1}")),
            ("{{ list_text }}", serde_json::json!("[1,2]")),
        ] {
            let got = engine.render_value(&serde_json::json!(expr), &ctx).unwrap();
            assert_eq!(got, expected, "{expr} must stay a string");
        }

        let replicas = engine
            .render_value(&serde_json::json!("{{ replicas }}"), &ctx)
            .unwrap();
        assert_eq!(replicas, serde_json::json!(1));
        assert!(replicas.is_number());

        let flag = engine
            .render_value(&serde_json::json!("{{ flag }}"), &ctx)
            .unwrap();
        assert_eq!(flag, serde_json::json!(true));

        let items = engine
            .render_value(&serde_json::json!("{{ items }}"), &ctx)
            .unwrap();
        assert_eq!(items, serde_json::json!(["a", "b"]));

        let obj = engine
            .render_value(&serde_json::json!("{{ obj }}"), &ctx)
            .unwrap();
        assert_eq!(
            obj,
            serde_json::json!({"item_name": "item1", "item_value": 100})
        );

        // A number that does not fit in an f64 mantissa must survive
        // as a number when it really is a number, and as a string when
        // it is a string. 387521147429720064 is exactly representable
        // as i64 but not as an f64 integer.
        let wide = serde_json::json!(387521147429720064_i64);
        ctx.insert("wide".to_string(), wide.clone());
        let got = engine
            .render_value(&serde_json::json!("{{ wide }}"), &ctx)
            .unwrap();
        assert_eq!(got, wide);
    }

    /// Templates that are not a single expression, and an explicit
    /// `| tojson` / `| fromjson`, still turn JSON text into values.
    /// That is the path `set:` blocks and authored JSON payloads use.
    #[test]
    fn test_json_text_templates_still_parse() {
        let engine = TemplateEngine::new();
        let mut ctx = HashMap::new();
        ctx.insert(
            "execution_id".to_string(),
            serde_json::json!("387521147429720064"),
        );
        ctx.insert("name".to_string(), serde_json::json!("World"));
        ctx.insert("n".to_string(), serde_json::json!(7));
        ctx.insert(
            "output".to_string(),
            serde_json::json!({"data": {"counter": 42, "label": "hi"}}),
        );
        ctx.insert("payload".to_string(), serde_json::json!("{\"a\":1}"));

        let authored = engine
            .render_value(
                &serde_json::json!(
                    r#"{"label": "x-{{ execution_id }}", "name": "{{ name }}", "n": {{ n }}}"#
                ),
                &ctx,
            )
            .unwrap();
        assert_eq!(
            authored,
            serde_json::json!({
                "label": "x-387521147429720064",
                "name": "World",
                "n": 7
            })
        );

        let via_tojson = engine
            .render_value(&serde_json::json!("{{ output.data | tojson }}"), &ctx)
            .unwrap();
        assert_eq!(
            via_tojson,
            serde_json::json!({"counter": 42, "label": "hi"}),
            "| tojson on a single expression still parses back to the value"
        );

        // No space before the filter name. Same contract.
        let via_tojson_tight = engine
            .render_value(&serde_json::json!("{{ output.data|tojson }}"), &ctx)
            .unwrap();
        assert_eq!(
            via_tojson_tight,
            serde_json::json!({"counter": 42, "label": "hi"})
        );

        // `| tojson` of a digits-only string quotes it, so the legacy
        // parse keeps the string. A bare `{{ execution_id }}` now does
        // the same without the filter.
        let quoted = engine
            .render_value(&serde_json::json!("{{ execution_id | tojson }}"), &ctx)
            .unwrap();
        assert_eq!(quoted, serde_json::json!("387521147429720064"));

        let via_fromjson = engine
            .render_value(&serde_json::json!("{{ payload | fromjson }}"), &ctx)
            .unwrap();
        assert_eq!(via_fromjson, serde_json::json!({"a": 1}));

        // A `|` inside a string is not the tojson filter.
        let literal = engine
            .render_value(&serde_json::json!("{{ 'a|tojson' }}"), &ctx)
            .unwrap();
        assert_eq!(literal, serde_json::json!("a|tojson"));

        // Two interpolations are text, then parsed only when the whole
        // rendered string is JSON. This one is not.
        let joined = engine
            .render_value(&serde_json::json!("{{ name }}-{{ execution_id }}"), &ctx)
            .unwrap();
        assert_eq!(joined, serde_json::json!("World-387521147429720064"));
    }
}
