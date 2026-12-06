//! The pure subset of NoETL's `rhai` tool.
//!
//! A `kind: rhai` step runs the same way in two places:
//!
//! - on a worker, through noetl-tools' `RhaiTool`, which registers
//!   [`register_pure`] and then the host-only functions in
//!   [`HOST_ONLY_FUNCTIONS`];
//! - inside a compiled playbook (noetl/server `plugins/playbook-wasm`), which
//!   registers [`register_pure`] only.
//!
//! Both build the step's scope with [`scope`] and convert the result with
//! [`dynamic_to_json`], so a script that calls only [`PURE_FUNCTIONS`] gives the
//! same JSON in both places.
//!
//! [`scan`] is the build-time purity check for a script: it refuses any use of
//! a host-only function, and any way to reach one indirectly (`eval`, `Fn`,
//! `call`, `curry`, `import`). Names come from Rhai's own tokenizer, so string
//! and comment boundaries are the ones the runtime uses.

#[cfg(feature = "engine")]
use std::collections::HashMap;

#[cfg(feature = "engine")]
pub use rhai;
#[cfg(test)]
use rhai::Token;
#[cfg(feature = "engine")]
use rhai::{Dynamic, Scope};
use rhai::{Engine, LexError, OptimizationLevel};

/// The host functions a compiled playbook provides. Deterministic: no
/// clock, network, filesystem or randomness. The logging family runs the
/// `log` hook passed to [`register_pure`] (a worker traces; a compiled
/// playbook drops the message).
pub const PURE_FUNCTIONS: &[&str] = &[
    "parse_json",
    "to_json",
    "contains",
    "contains_any",
    "sha256_hex",
    "log",
    "print",
    "debug",
    "info",
    "warn",
    "error",
];

/// Functions only a worker has: I/O, the clock, sleeping, randomness, and the
/// credential helpers (`hmac_sha256_hex` and `eq_ct` are deterministic, but they
/// exist to handle secrets, which a compiled playbook never sees). A script
/// that names any of these cannot be compiled.
pub const HOST_ONLY_FUNCTIONS: &[&str] = &[
    "http_get",
    "http_post",
    "http_delete",
    "http_get_auth",
    "http_post_auth",
    "http_delete_auth",
    "get_gcp_token",
    "timestamp",
    "timestamp_ms",
    "sleep",
    "sleep_ms",
    "random_digits",
    "random_token",
    "hmac_sha256_hex",
    "eq_ct",
];

/// Ways to reach a function by name at run time, which a static check can't
/// see through. `timestamp` (rhai's own clock) is already in
/// [`HOST_ONLY_FUNCTIONS`].
pub const DYNAMIC_SYMBOLS: &[&str] = &["eval", "Fn", "call", "curry", "import"];

/// Log levels of the logging family, for the hook.
#[cfg(feature = "engine")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Level {
    Debug,
    Info,
    Warn,
    Error,
}

#[cfg(feature = "engine")]
/// Register the pure functions. `log` receives every `log`/`print`/`debug`/
/// `info`/`warn`/`error` call.
pub fn register_pure<L>(engine: &mut Engine, log: L)
where
    L: Fn(Level, &str) + Send + Sync + Clone + 'static,
{
    for (name, level) in [
        ("log", Level::Info),
        ("print", Level::Info),
        ("debug", Level::Debug),
        ("info", Level::Info),
        ("warn", Level::Warn),
        ("error", Level::Error),
    ] {
        let log = log.clone();
        engine.register_fn(name, move |msg: &str| log(level, msg));
    }

    engine.register_fn("parse_json", |s: &str| -> Dynamic {
        match serde_json::from_str::<serde_json::Value>(s) {
            Ok(v) => json_to_dynamic(&v),
            Err(_) => Dynamic::UNIT,
        }
    });

    engine.register_fn("to_json", |val: Dynamic| -> String {
        let json = dynamic_to_json(&val);
        serde_json::to_string(&json).unwrap_or_else(|_| "null".to_string())
    });

    engine.register_fn("contains", |s: &str, substr: &str| -> bool {
        s.contains(substr)
    });

    engine.register_fn("contains_any", |s: &str, substrs: rhai::Array| -> bool {
        for item in substrs {
            if let Ok(substr) = item.into_string() {
                if s.contains(substr.as_str()) {
                    return true;
                }
            }
        }
        false
    });

    engine.register_fn("sha256_hex", |s: &str| hex_lower(&sha256(s.as_bytes())));
}

#[cfg(feature = "engine")]
/// A compiled playbook's engine: `Engine::new()` plus the pure functions,
/// logging dropped, `eval` disabled.
pub fn pure_engine() -> Engine {
    let mut engine = Engine::new();
    register_pure(&mut engine, |_, _| {});
    engine.disable_symbol("eval");
    // Rhai's standard library registers `sleep` and `timestamp`. They are
    // searched after the global namespace, so these failing overloads win
    // and a function-name string cannot reach the real ones either.
    // `http_*` is not in Rhai's library; only the worker registers it.
    fn deny_host() -> Result<(), Box<rhai::EvalAltResult>> {
        Err(rhai::EvalAltResult::ErrorRuntime(
            "not available in a compiled playbook".into(),
            rhai::Position::NONE,
        )
        .into())
    }
    engine.register_fn("sleep", |_: i64| deny_host());
    engine.register_fn("sleep", |_: f64| deny_host());
    engine.register_fn("timestamp", deny_host);
    engine
}

#[cfg(feature = "engine")]
/// The step's scope, exactly as the rhai tool builds it: the `args`, then
/// every context variable, then `execution_id`, `step` and `server_url`.
pub fn scope<'a, V>(
    args: &HashMap<String, String>,
    variables: V,
    execution_id: i64,
    step: &str,
    server_url: &str,
) -> Scope<'static>
where
    V: IntoIterator<Item = (&'a String, &'a serde_json::Value)>,
{
    let mut scope = Scope::new();
    for (k, v) in args {
        scope.push(k.clone(), v.clone());
    }
    for (k, v) in variables {
        scope.push(k.clone(), json_to_dynamic(v));
    }
    scope.push("execution_id", execution_id);
    scope.push("step", step.to_string());
    scope.push("server_url", server_url.to_string());
    scope
}

#[cfg(feature = "engine")]
/// Run `code` and return its value as JSON. The error text is the rhai tool's.
pub fn eval(engine: &Engine, scope: &mut Scope, code: &str) -> Result<serde_json::Value, String> {
    engine
        .eval_with_scope::<Dynamic>(scope, code)
        .map(|r| dynamic_to_json(&r))
        .map_err(|e| format!("Rhai error: {e}"))
}

/// Why a script cannot be compiled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Impure {
    pub symbol: String,
    pub line: usize,
}

/// Lexical failures are reported through [`Impure::symbol`] with one of these
/// values. They are wrapped in `<>` so they cannot collide with a Rhai
/// identifier, and [`Display`] prints the reason rather than the host-function
/// message. Rhai reports an unclosed character literal as an unterminated
/// string, so there is no separate character variant.
const UNTERMINATED_STRING: &str = "<unterminated string>";
const UNPARSEABLE_STRING: &str = "<unparseable string>";
const UNPARSEABLE_CHAR: &str = "<unparseable character>";
const UNPARSEABLE: &str = "<unparseable>";
const LONE_CR: &str = "<lone carriage return>";
const POSITION_OVERFLOW: &str = "<position overflow>";
const NON_LITERAL_FN: &str = "<non-literal function pointer>";

/// Rhai stores a position in two `u16`s. Past this, the recorded span stops moving.
const MAX_POSITION: usize = 65535;

impl std::fmt::Display for Impure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(reason) = lexical_failure_reason(&self.symbol) {
            write!(f, "line {}: {reason}", self.line)
        } else {
            write!(
                f,
                "line {}: '{}' is not available in a compiled playbook (pure functions: {:?})",
                self.line, self.symbol, PURE_FUNCTIONS
            )
        }
    }
}

fn lexical_failure_reason(symbol: &str) -> Option<&str> {
    let inner = symbol.strip_prefix('<')?.strip_suffix('>')?;
    match inner {
        "unterminated string"
        | "unparseable string"
        | "unparseable character"
        | "unparseable"
        | "lone carriage return"
        | "position overflow"
        | "non-literal function pointer" => Some(inner),
        _ => None,
    }
}

/// The build-time purity check. Names come from the AST `Engine::compile`
/// builds with Rhai's own parser and tokenizer, so string and comment
/// boundaries are the ones the runtime uses. A backtick string is literal
/// (only `${` is special) and a `//` comment ends at `\n` or `\r`.
///
/// `Engine::lex` alone is not enough: the parser, not the lexer, resumes a
/// backtick string after `${ ... }`. Compiling and walking the tree follows
/// that. A script that fails to compile is impure.
///
/// Deliberately conservative: a variable or map key written as a bare
/// identifier with one of those names (`#{ timestamp: 1 }`) is refused too.
/// Quote the key (`#{ "timestamp": 1 }`) or rename the variable.
pub fn scan(code: &str) -> Result<(), Impure> {
    match judged(code) {
        (_, Some(fail)) => Err(fail),
        (_, None) => Ok(()),
    }
}

/// Names the compiled AST uses outside string and comment text, with their
/// 1-based line: calls, methods, variables, map keys, imports, and script
/// functions. Empty when the script does not compile.
pub fn identifiers(code: &str) -> Vec<(&str, usize)> {
    judged(code).0
}

fn judged(code: &str) -> (Vec<(&str, usize)>, Option<Impure>) {
    if let Some(fail) = position_guard(code) {
        return (Vec::new(), Some(fail));
    }
    let engine = scripting_engine();
    let ast = match engine.compile(code) {
        Ok(ast) => ast,
        Err(err) => return (Vec::new(), Some(impure_from_parse(&err))),
    };
    let mut found = Finder {
        code,
        idents: Vec::new(),
        fail: None,
    };
    // `AST::walk` visits every statement and expression, including the
    // statement blocks stored on script-function bodies. That is the body
    // itself; nothing is sliced back out of the source.
    ast.walk(&mut |path| {
        found.note(path);
        true
    });
    for def in ast.iter_fn_def() {
        let at = def.body.start_position();
        found.consider(def.name.as_str(), at);
        for param in &def.params {
            found.consider(param.as_str(), at);
        }
    }
    (found.idents, found.fail)
}

/// Refuse inputs that make Rhai's `u16` positions stop tracking the source:
/// a carriage return that is not part of `\r\n`, or a line/column past 65,535.
fn position_guard(code: &str) -> Option<Impure> {
    let mut line = 1usize;
    let mut col = 0usize;
    let mut chars = code.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\r' {
            if chars.peek() == Some(&'\n') {
                continue;
            }
            return Some(Impure {
                symbol: LONE_CR.to_string(),
                line,
            });
        }
        if ch == '\n' {
            line += 1;
            col = 0;
            if line > MAX_POSITION {
                return Some(Impure {
                    symbol: POSITION_OVERFLOW.to_string(),
                    line: MAX_POSITION,
                });
            }
            continue;
        }
        col += 1;
        if col > MAX_POSITION {
            return Some(Impure {
                symbol: POSITION_OVERFLOW.to_string(),
                line,
            });
        }
    }
    None
}

struct Finder<'a> {
    code: &'a str,
    idents: Vec<(&'a str, usize)>,
    fail: Option<Impure>,
}

impl<'a> Finder<'a> {
    fn consider(&mut self, name: &str, pos: rhai::Position) {
        let line = pos.line().unwrap_or(1);
        if let Some(slice) = span_at(self.code, line, pos.position(), name) {
            self.idents.push((slice, line));
        }
        if self.fail.is_none() && is_forbidden(name) {
            self.fail = Some(Impure {
                symbol: name.to_string(),
                line,
            });
        }
    }

    fn note(&mut self, path: &[rhai::ASTNode]) {
        let Some(node) = path.last() else {
            return;
        };
        match *node {
            rhai::ASTNode::Stmt(stmt) => self.note_stmt(stmt),
            rhai::ASTNode::Expr(expr) => self.note_expr(path, expr),
            // `ASTNode` is non-exhaustive. A node we do not know about can
            // hide a call, so it is impure.
            _ => self.unknown(node.position()),
        }
    }

    /// Names on this statement, plus children `AST::walk` does not visit.
    ///
    /// Rhai 1.26.1's `Stmt::walk` skips:
    /// - `break`/`continue` values (`BreakLoop`)
    /// - the `catch` expression (`TryCatch`, usually just the variable)
    /// - the unused `branch` block of `while` / `do` / `for` (empty today)
    /// - `switch` expressions that are not indexed by a case, range, or default
    ///
    /// `return` and `throw` values are visited by Rhai. They are walked again
    /// here so a later edit to that match cannot hide them.
    fn note_stmt(&mut self, stmt: &rhai::Stmt) {
        use rhai::Stmt::*;
        match stmt {
            Noop(_) => {}
            If(_, _) | Block(_) | Expr(_) | Assignment(_) => {}
            Switch(sw, _) => {
                for case in &sw.1.expressions {
                    self.walk_expr(&case.lhs);
                    self.walk_expr(&case.rhs);
                }
            }
            While(flow, _) | Do(flow, _, _) => self.walk_block(&flow.branch),
            For(info, _) => {
                self.consider(info.0.as_str(), info.0.pos);
                if let Some(counter) = &info.1 {
                    self.consider(counter.as_str(), counter.pos);
                }
                self.walk_block(&info.2.branch);
            }
            Var(info, _, _) => self.consider(info.0.as_str(), info.0.pos),
            FnCall(call, pos) => self.consider_call(call, *pos, false, false),
            TryCatch(flow, _) => self.walk_expr(&flow.expr),
            BreakLoop(expr, _, _) | Return(expr, _, _) => {
                if let Some(expr) = expr {
                    self.walk_expr(expr);
                }
            }
            Import(info, pos) => {
                self.consider("import", *pos);
                self.consider(info.1.as_str(), info.1.pos);
            }
            Export(info, _) => {
                self.consider(info.0.as_str(), info.0.pos);
                self.consider(info.1.as_str(), info.1.pos);
            }
            Share(list) => {
                for (ident, _) in list.iter() {
                    self.consider(ident.as_str(), ident.pos);
                }
            }
            _ => self.unknown(stmt.position()),
        }
    }

    /// Names on this expression. Children are visited by `Expr::walk`, except
    /// a map's keys (they are idents, not expressions) and a custom-syntax
    /// token that is not an input expression.
    fn note_expr(&mut self, path: &[rhai::ASTNode], expr: &rhai::Expr) {
        use rhai::Expr::*;
        match expr {
            DynamicConstant(_, _)
            | BoolConstant(_, _)
            | IntegerConstant(_, _)
            | FloatConstant(_, _)
            | CharConstant(_, _)
            | StringConstant(_, _)
            | Unit(_)
            | ThisPtr(_)
            | InterpolatedString(_, _)
            | Array(_, _)
            | Stmt(_)
            | Dot(_, _, _)
            | Index(_, _, _)
            | And(_, _)
            | Or(_, _)
            | Coalesce(_, _) => {}
            Variable(info, _, pos) => self.consider(info.1.as_str(), *pos),
            Property(info, pos) => self.consider(info.2.as_str(), *pos),
            MethodCall(call, pos) => self.consider_call(call, *pos, true, false),
            FnCall(call, pos) => {
                self.consider_call(call, *pos, false, self.generated_curry(path, call))
            }
            Map(map, _) => {
                for (ident, _) in map.0.iter() {
                    // `#{ "timestamp": 1 }` and `#{ timestamp: 1 }` both become
                    // an `Ident`. Only the bare key is a name; a quote in the
                    // source means the key is a string.
                    if !quoted_at(self.code, ident.pos) {
                        self.consider(ident.as_str(), ident.pos);
                    }
                }
            }
            Custom(custom, pos) => {
                for token in &custom.tokens {
                    self.consider(token.as_str(), *pos);
                }
            }
            _ => self.unknown(expr.position()),
        }
    }

    fn consider_call(
        &mut self,
        call: &rhai::FnCallExpr,
        pos: rhai::Position,
        method: bool,
        skip_name: bool,
    ) {
        if !skip_name {
            self.consider(call.name.as_str(), pos);
        }
        // A callback parameter accepts a function name as a string (`"sleep"`,
        // `"sl" + "eep"`, or a variable). Only a literal closure is a known
        // function body the rest of this walk can see.
        self.require_literal_closures(call.name.as_str(), call.args.as_ref(), method, pos);
    }

    fn require_literal_closures(
        &mut self,
        name: &str,
        args: &[rhai::Expr],
        method: bool,
        pos: rhai::Position,
    ) {
        let native_arity = if method { args.len() + 1 } else { args.len() };
        let Some(overloads) = fnptr_overloads().get(name) else {
            return;
        };
        let same_arity: Vec<_> = overloads
            .iter()
            .filter(|overload| overload.arity == native_arity)
            .collect();
        if same_arity.is_empty() {
            return;
        }
        for (arg_index, arg) in args.iter().enumerate() {
            let native_index = if method { arg_index + 1 } else { arg_index };
            let callback_overloads = same_arity
                .iter()
                .filter(|overload| is_callback_slot(overloads, overload, native_index))
                .count();
            if callback_overloads == 0 || is_literal_closure(arg) {
                continue;
            }
            // Every overload uses the slot as a callback, so the argument has
            // to be a closure. `map`, `filter`, and `sort` are in this group.
            if callback_overloads == same_arity.len() {
                self.non_literal_fnptr(pos);
                continue;
            }
            // A value overload shares the slot (`index_of(4)`, `drain(0..2)`).
            // The deprecated string overload still calls `FnPtr::new` first,
            // so a string, a concatenation, or a variable is a function name.
            if STRING_NAME_ALIASES.contains(&name) && !is_non_name_value(arg) {
                self.non_literal_fnptr(pos);
            }
        }
    }

    fn non_literal_fnptr(&mut self, pos: rhai::Position) {
        if self.fail.is_none() {
            self.fail = Some(Impure {
                symbol: NON_LITERAL_FN.to_string(),
                line: pos.line().unwrap_or(1),
            });
        }
    }

    /// A capturing closure is compiled as `Share` of the captured names plus
    /// one `curry(...)` of the anonymous function. That `curry` is not a call
    /// the script wrote. A `curry` written in the script is not in that shape.
    fn generated_curry(&self, path: &[rhai::ASTNode], call: &rhai::FnCallExpr) -> bool {
        if call.name.as_str() != "curry" || call.op_token.is_some() || path.len() < 3 {
            return false;
        }
        let rhai::ASTNode::Expr(rhai::Expr::Stmt(block)) = path[path.len() - 3] else {
            return false;
        };
        let stmts = block.statements();
        stmts.len() == 2
            && matches!(stmts[0], rhai::Stmt::Share(_))
            && matches!(stmts[1], rhai::Stmt::Expr(_))
    }

    fn walk_expr(&mut self, expr: &rhai::Expr) {
        let mut path = Vec::new();
        expr.walk(&mut path, &mut |nodes| {
            self.note(nodes);
            true
        });
    }

    fn walk_block(&mut self, block: &rhai::StmtBlock) {
        for stmt in block.statements() {
            let mut path = Vec::new();
            stmt.walk(&mut path, &mut |nodes| {
                self.note(nodes);
                true
            });
        }
    }

    fn unknown(&mut self, pos: rhai::Position) {
        if self.fail.is_none() {
            self.fail = Some(Impure {
                symbol: UNPARSEABLE.to_string(),
                line: pos.line().unwrap_or(1),
            });
        }
    }
}

fn quoted_at(code: &str, pos: rhai::Position) -> bool {
    byte_at(code, pos).is_some_and(|i| code.as_bytes().get(i) == Some(&b'"'))
}

/// One registered function. `fnptr` and `name_string` are native parameter
/// indexes. A string parameter is a function name when another overload of
/// the same arity takes `FnPtr` there (`array.map("sleep")`).
struct Overload {
    arity: usize,
    fnptr: Vec<usize>,
    name_string: Vec<usize>,
}

/// Built from the standard library on `Engine::new`, so a new callback
/// method cannot appear without being checked.
fn fnptr_overloads() -> &'static std::collections::HashMap<String, Vec<Overload>> {
    static CACHE: std::sync::OnceLock<std::collections::HashMap<String, Vec<Overload>>> =
        std::sync::OnceLock::new();
    CACHE.get_or_init(|| {
        let engine = scripting_engine();
        let fnptr = std::any::TypeId::of::<rhai::FnPtr>();
        let text = std::any::TypeId::of::<rhai::ImmutableString>();
        let text_ref = std::any::TypeId::of::<&str>();
        let text_owned = std::any::TypeId::of::<String>();
        let mut map = std::collections::HashMap::<String, Vec<Overload>>::new();
        for (name, overload) in engine.collect_fn_metadata(
            None,
            |info| {
                let meta = info.metadata;
                let mut fnptr_at = Vec::new();
                let mut name_string = Vec::new();
                for (index, ty) in meta.param_types.iter().enumerate() {
                    if *ty == fnptr {
                        fnptr_at.push(index);
                    } else if *ty == text || *ty == text_ref || *ty == text_owned {
                        name_string.push(index);
                    }
                }
                Some((
                    meta.name.to_string(),
                    Overload {
                        arity: meta.param_types.len(),
                        fnptr: fnptr_at,
                        name_string,
                    },
                ))
            },
            true,
        ) {
            map.entry(name).or_default().push(overload);
        }
        map.retain(|_, overloads| overloads.iter().any(|overload| !overload.fnptr.is_empty()));
        map
    })
}

fn is_callback_slot(overloads: &[Overload], overload: &Overload, index: usize) -> bool {
    if overload.fnptr.contains(&index) {
        return true;
    }
    overload.name_string.contains(&index)
        && overloads
            .iter()
            .any(|other| other.arity == overload.arity && other.fnptr.contains(&index))
}

/// Rhai 1.26.1 still registers these under the old "pass a function name"
/// API. A string parameter at the same index as an `FnPtr` parameter calls
/// that function (`array.index_of("sleep")`). `debug` and `to_debug` also
/// have both types, but there the string is the value being printed.
const STRING_NAME_ALIASES: &[&str] = &[
    "all",
    "dedup",
    "drain",
    "filter",
    "index_of",
    "map",
    "reduce",
    "reduce_rev",
    "retain",
    "some",
    "sort",
];

/// A value that cannot be the name of a function: a number, bool, character,
/// unit, array, map, or range. A string, a variable, or a call can.
fn is_non_name_value(expr: &rhai::Expr) -> bool {
    match expr {
        rhai::Expr::IntegerConstant(..)
        | rhai::Expr::FloatConstant(..)
        | rhai::Expr::BoolConstant(..)
        | rhai::Expr::CharConstant(..)
        | rhai::Expr::Unit(..)
        | rhai::Expr::Array(..)
        | rhai::Expr::Map(..) => true,
        rhai::Expr::FnCall(call, _) => matches!(
            call.op_token,
            Some(rhai::Token::ExclusiveRange | rhai::Token::InclusiveRange)
        ),
        _ => false,
    }
}

fn is_literal_closure(expr: &rhai::Expr) -> bool {
    match expr {
        // A string name such as `"sleep"` is also compiled to an `FnPtr`, but
        // that pointer names a native function. A closure the script wrote is
        // anonymous (`anon$...`) and its body is in the AST.
        rhai::Expr::DynamicConstant(value, _) => is_anonymous_fnptr(value),
        rhai::Expr::Stmt(block) => is_generated_closure_block(block),
        _ => false,
    }
}

fn is_anonymous_fnptr(value: &rhai::Dynamic) -> bool {
    value
        .clone()
        .try_cast::<rhai::FnPtr>()
        .is_some_and(|ptr| ptr.is_anonymous())
}

/// `Share` of captured variables plus `curry` of the anonymous function.
fn is_generated_closure_block(block: &rhai::StmtBlock) -> bool {
    let stmts = block.statements();
    if stmts.len() != 2 || !matches!(stmts[0], rhai::Stmt::Share(_)) {
        return false;
    }
    match &stmts[1] {
        rhai::Stmt::Expr(expr) => match expr.as_ref() {
            rhai::Expr::FnCall(call, _) => {
                call.name.as_str() == "curry"
                    && call.op_token.is_none()
                    && matches!(
                        call.args.first(),
                        Some(rhai::Expr::DynamicConstant(value, _)) if is_anonymous_fnptr(value)
                    )
            }
            rhai::Expr::DynamicConstant(value, _) => is_anonymous_fnptr(value),
            _ => false,
        },
        _ => false,
    }
}

fn scripting_engine() -> Engine {
    let mut engine = Engine::new();
    // Parsing only. Optimization does not change which names the tokenizer sees.
    engine.set_optimization_level(OptimizationLevel::None);
    engine
}

fn is_forbidden(name: &str) -> bool {
    HOST_ONLY_FUNCTIONS.contains(&name) || DYNAMIC_SYMBOLS.contains(&name)
}

#[cfg(test)]
fn token_name(token: &Token) -> Option<&str> {
    let name = match token {
        Token::Identifier(s) | Token::Reserved(s) => s.as_str(),
        Token::Custom(s) => s.as_str(),
        other if other.is_literal() => other.literal_syntax(),
        _ => return None,
    };
    is_name(name).then_some(name)
}

#[cfg(test)]
fn is_name(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(c) if c == '_' || c.is_ascii_alphabetic() => {
            chars.all(|c| c == '_' || c.is_ascii_alphanumeric())
        }
        _ => false,
    }
}

fn impure_from_parse(err: &rhai::ParseError) -> Impure {
    let line = err.position().line().unwrap_or(1);
    match err.err_type() {
        rhai::ParseErrorType::BadInput(lex) => impure_from_lex(lex, line),
        _ => Impure {
            symbol: UNPARSEABLE.to_string(),
            line,
        },
    }
}

fn impure_from_lex(err: &LexError, line: usize) -> Impure {
    let symbol = match err {
        LexError::UnterminatedString => UNTERMINATED_STRING,
        LexError::MalformedChar(_) => UNPARSEABLE_CHAR,
        LexError::UnexpectedInput(_) | LexError::ImproperSymbol(_, _) => UNPARSEABLE_STRING,
        _ => UNPARSEABLE,
    };
    Impure {
        symbol: symbol.to_string(),
        line,
    }
}

/// Slice `name` out of `code` at Rhai's 1-based line and character position.
///
/// Rhai counts a line break at `\n` and at `\r` (`\r\n` is one break), and the
/// character index counts Unicode scalars. Identifiers are ASCII, so `name.len()`
/// is the byte length.
fn span_at<'a>(code: &'a str, line: usize, char_pos: Option<usize>, name: &str) -> Option<&'a str> {
    let byte = byte_at(
        code,
        rhai::Position::new(line as u16, char_pos.unwrap_or(1) as u16),
    )?;
    let end = byte.checked_add(name.len())?;
    code.get(byte..end).filter(|slice| *slice == name)
}

/// Byte index of `pos` in `code`. Rhai breaks a line on `\n` only (`\r\n`
/// breaks once, at the `\n`). A lone `\r` is rejected before this runs.
/// Character positions count Unicode scalars and are 1-based; `None` means
/// the first character on the line.
fn byte_at(code: &str, pos: rhai::Position) -> Option<usize> {
    let line = pos.line().unwrap_or(1);
    let mut chars = code.char_indices().peekable();
    let mut cur = 1usize;
    while cur < line {
        match chars.next()? {
            (_, '\r') if chars.peek().is_some_and(|(_, c)| *c == '\n') => {
                chars.next();
                cur += 1;
            }
            (_, '\n') => cur += 1,
            _ => {}
        }
    }
    let skip = pos.position().unwrap_or(1).saturating_sub(1);
    for _ in 0..skip {
        chars.next()?;
    }
    chars.next().map(|(byte, _)| byte)
}

// JSON <-> Dynamic, exactly as the rhai tool has always converted.

#[cfg(feature = "engine")]
pub fn json_to_dynamic(value: &serde_json::Value) -> Dynamic {
    match value {
        serde_json::Value::Null => Dynamic::UNIT,
        serde_json::Value::Bool(b) => Dynamic::from(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Dynamic::from(i)
            } else if let Some(f) = n.as_f64() {
                Dynamic::from(f)
            } else {
                Dynamic::UNIT
            }
        }
        serde_json::Value::String(s) => Dynamic::from(s.clone()),
        serde_json::Value::Array(arr) => {
            let rhai_arr: rhai::Array = arr.iter().map(json_to_dynamic).collect();
            Dynamic::from(rhai_arr)
        }
        serde_json::Value::Object(obj) => {
            let mut map = rhai::Map::new();
            for (k, v) in obj {
                map.insert(k.clone().into(), json_to_dynamic(v));
            }
            Dynamic::from(map)
        }
    }
}

#[cfg(feature = "engine")]
pub fn dynamic_to_json(value: &Dynamic) -> serde_json::Value {
    if value.is_unit() {
        serde_json::Value::Null
    } else if let Ok(b) = value.as_bool() {
        serde_json::Value::Bool(b)
    } else if let Ok(i) = value.as_int() {
        serde_json::Value::Number(i.into())
    } else if let Ok(f) = value.as_float() {
        serde_json::Number::from_f64(f)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null)
    } else if let Ok(s) = value.clone().into_string() {
        serde_json::Value::String(s)
    } else if value.is_array() {
        let arr = value.clone().into_array().unwrap_or_default();
        serde_json::Value::Array(arr.iter().map(dynamic_to_json).collect())
    } else if value.is_map() {
        let map = value.clone().into_typed_array::<(String, Dynamic)>().ok();
        if let Some(entries) = map {
            let obj: serde_json::Map<String, serde_json::Value> = entries
                .into_iter()
                .map(|(k, v)| (k, dynamic_to_json(&v)))
                .collect();
            serde_json::Value::Object(obj)
        } else if let Some(rhai_map) = value.clone().try_cast::<rhai::Map>() {
            let obj: serde_json::Map<String, serde_json::Value> = rhai_map
                .into_iter()
                .map(|(k, v)| (k.to_string(), dynamic_to_json(&v)))
                .collect();
            serde_json::Value::Object(obj)
        } else {
            serde_json::Value::String(value.to_string())
        }
    } else {
        serde_json::Value::String(value.to_string())
    }
}

#[cfg(feature = "engine")]
pub fn sha256(data: &[u8]) -> [u8; 32] {
    use sha2::Digest;
    sha2::Sha256::digest(data).into()
}

#[cfg(feature = "engine")]
pub fn hex_lower(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(all(test, feature = "engine"))]
mod tests {
    use super::*;
    use serde_json::json;

    fn run(code: &str, vars: serde_json::Value) -> serde_json::Value {
        let vars: HashMap<String, serde_json::Value> = serde_json::from_value(vars).unwrap();
        let mut s = scope(&HashMap::new(), &vars, 1, "s", "");
        eval(&pure_engine(), &mut s, code).unwrap()
    }

    #[test]
    fn the_pure_functions_work() {
        assert_eq!(
            run(r#"parse_json("{\"a\":[1,2]}").a[1]"#, json!({})),
            json!(2)
        );
        assert_eq!(
            run(r#"to_json(#{b: 1, a: "x"})"#, json!({})),
            json!(r#"{"a":"x","b":1}"#)
        );
        assert_eq!(
            run(r#"contains_any("snow day", ["rain", "snow"])"#, json!({})),
            json!(true)
        );
        assert_eq!(
            run(r#"sha256_hex("abc")"#, json!({})),
            json!("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
        );
        assert_eq!(run(r#"log("x"); warn("y"); 7"#, json!({})), json!(7));
    }

    #[test]
    fn the_scope_carries_context_and_metadata() {
        assert_eq!(
            run(
                "start.cfg.model + ':' + step + ':' + execution_id",
                json!({"start": {"cfg": {"model": "m"}}})
            ),
            json!("m:s:1")
        );
    }

    #[test]
    fn the_compiled_engine_has_no_host_functions() {
        let mut s = Scope::new();
        for f in HOST_ONLY_FUNCTIONS.iter().filter(|f| **f != "timestamp") {
            let r = pure_engine().eval_with_scope::<Dynamic>(&mut s, &format!("{f}(\"x\")"));
            assert!(r.is_err(), "{f} is callable");
        }
        assert!(pure_engine().eval::<Dynamic>(r#"eval("1")"#).is_err());
        // Rhai's own standard library ships `sleep` and `timestamp`. The pure
        // engine shadows them so a compiled playbook cannot run either, including
        // through a function-name string. `http_*` is not in that library.
        let started = std::time::Instant::now();
        assert!(pure_engine().eval::<Dynamic>("sleep(1)").is_err());
        assert!(pure_engine().eval::<Dynamic>("timestamp()").is_err());
        assert!(pure_engine()
            .eval::<Dynamic>(r#"[30].map("sleep")"#)
            .is_err());
        assert!(pure_engine().eval::<Dynamic>(r#"http_get("x")"#).is_err());
        assert!(
            started.elapsed() < std::time::Duration::from_millis(500),
            "pure engine slept"
        );
    }

    #[test]
    fn scan_accepts_pure_code() {
        let code = r#"
            // http_get("x") in a comment is fine
            /* and timestamp() /* nested */ here */
            let s = "call http_get(\"y\") in a string";
            let c = 'e';
            let t = `text eval() ${ to_json(#{a: 1}) } more`;
            let call_llm = parse_json("{}");
            let n = 1e5 + 0x1f;
            if contains_any(s, ["a"]) { log(t) }
            call_llm
        "#;
        assert_eq!(scan(code), Ok(()));
    }

    #[test]
    fn scan_refuses_host_only_and_dynamic_symbols() {
        for (code, sym) in [
            ("let r = http_get(\"u\");", "http_get"),
            ("timestamp()", "timestamp"),
            ("let x = 1;\nsleep(1)", "sleep"),
            ("random_token(8)", "random_token"),
            ("eval(\"1\")", "eval"),
            ("let f = Fn(\"http_\" + \"get\"); f.call(1)", "Fn"),
            ("import \"m\" as m;", "import"),
            ("`a ${ timestamp_ms() } b`", "timestamp_ms"),
        ] {
            let e = scan(code).unwrap_err();
            assert_eq!(e.symbol, sym, "{code}");
        }
        assert_eq!(scan("let a = 1;\n\nget_gcp_token()").unwrap_err().line, 3);
    }
}

/// Raw-string bypass and fail-closed literal tests. These do not need the
/// `engine` feature: the scanner has no runtime dependency.
#[cfg(test)]
mod raw_string_scan {
    use super::*;

    fn names(code: &str) -> Vec<&str> {
        identifiers(code).into_iter().map(|(n, _)| n).collect()
    }

    #[test]
    fn raw_string_bypass_does_not_hide_sleep() {
        // The closer is `"#`. An older scanner ended the string at the inner
        // quote, then treated `"#` as an unterminated string running to EOF,
        // so `sleep` never reached the purity check.
        let code = r##"let s = #"a" b"#; sleep(30)"##;
        let e = scan(code).unwrap_err();
        assert_eq!(e.symbol, "sleep");
        assert_eq!(e.line, 1);
        let found = names(code);
        assert!(found.contains(&"sleep"), "{found:?}");
        assert!(!found.contains(&"b"), "{found:?}");
    }

    #[test]
    fn multihash_raw_strings_keep_embedded_quotes_and_hashes() {
        // Rhai's own example: the inner `"#` is text, not a closer, when the
        // opener used two hashes.
        assert_eq!(scan(r###"let s = ##"hello #"# world"##; s"###), Ok(()));
        assert_eq!(
            scan(r###"let s = ##"hello #"# world"##; sleep(1)"###)
                .unwrap_err()
                .symbol,
            "sleep"
        );

        let two = r###"let s = ##"say "hi" # there"##; sleep(1)"###;
        assert_eq!(scan(two).unwrap_err().symbol, "sleep");
        let three = r####"let s = ###"a " b # c ## d"###; http_get("u")"####;
        assert_eq!(scan(three).unwrap_err().symbol, "http_get");

        // Same bodies with no trailing call: names inside the literal are not calls.
        assert_eq!(
            scan(r###"let s = ##"sleep(30) "still" # inside"##"###),
            Ok(())
        );
        assert_eq!(
            scan(r####"let s = ###"http_get("u") # not a call"###"####),
            Ok(())
        );
    }

    #[test]
    fn forbidden_name_inside_a_raw_string_stays_pure() {
        assert_eq!(scan(r##"let s = #"sleep(30); http_get("u")"#"##), Ok(()));
        assert_eq!(scan(r###"let s = ##"sleep(1)"##"###), Ok(()));
        assert_eq!(scan(r####"let s = ###"http_get("u")"###"####), Ok(()));
        let found = names(r##"let s = #"http_get("u")"#"##);
        assert!(!found.contains(&"http_get"), "{found:?}");
        assert!(!found.contains(&"sleep"), "{found:?}");
    }

    #[test]
    fn unterminated_raw_and_normal_strings_are_impure() {
        let raw = scan(r##"let s = #"unterminated"##).unwrap_err();
        assert_eq!(raw.symbol, "<unterminated string>");
        assert_eq!(raw.line, 1);
        assert_eq!(raw.to_string(), "line 1: unterminated string");

        let normal = scan("let s = \"unterminated").unwrap_err();
        assert_eq!(normal.symbol, "<unterminated string>");

        // No forbidden name at all: still rejected. Swallowing the tail used
        // to make this look pure.
        assert!(scan("let s = \"hello").is_err());

        let later = scan("let a = 1;\nlet s = \"oops").unwrap_err();
        assert_eq!(later.symbol, "<unterminated string>");
        assert_eq!(later.line, 2);
    }

    #[test]
    fn forbidden_call_after_a_raw_string_is_visible() {
        assert_eq!(
            scan(r##"let s = #"ok"#; http_get("u")"##)
                .unwrap_err()
                .symbol,
            "http_get"
        );
        assert_eq!(
            scan(r##"let s = #"ok"#; sleep(30)"##).unwrap_err().symbol,
            "sleep"
        );
        // A newline inside the raw string must not shift the call onto the
        // wrong line or hide it. The semicolon is what makes this a script
        // Rhai will actually run.
        let code = "#\"\n\"#;\nsleep(1)";
        assert_eq!(sleep_invocations(code), 1);
        let e = scan(code).unwrap_err();
        assert_eq!(e.symbol, "sleep");
        assert_eq!(e.line, 3);
    }

    #[test]
    fn unterminated_or_unparseable_literals_do_not_hide_the_tail() {
        // Rhai consumes the rest of an unclosed string, so `sleep` is not a
        // call. The script still fails to tokenize, which is impure.
        let hidden = "let s = \"oops; sleep(1)";
        assert!(!names(hidden).contains(&"sleep"), "{:?}", names(hidden));
        assert_eq!(scan(hidden).unwrap_err().symbol, "<unterminated string>");
        assert_eq!(sleep_invocations(hidden), 0);

        // Rhai's lexer reports an unclosed character as an unterminated string.
        assert_eq!(
            scan("let c = 'a").unwrap_err().symbol,
            "<unterminated string>"
        );
        // An unclosed block comment runs to EOF in Rhai, so the call inside
        // it does not execute. `scan` follows that tokenizer.
        let commented = "let x = 1; /* sleep(30)";
        assert_eq!(sleep_invocations(commented), 0);
        assert!(names(commented).iter().all(|n| *n != "sleep"));
        assert_eq!(
            scan("let s = ##not a string").unwrap_err().symbol,
            "<unparseable string>"
        );
        assert_eq!(
            scan("let c = ''").unwrap_err().symbol,
            "<unparseable character>"
        );
        assert_eq!(
            scan("let c = 'ab'; sleep(1)").unwrap_err().symbol,
            "<unparseable character>"
        );
        assert_eq!(
            scan("let t = `hello").unwrap_err().symbol,
            "<unterminated string>"
        );

        // Well-formed character literals, including escapes, stay pure.
        assert_eq!(
            scan(r"let c = 'e'; let d = '\n'; let q = '\''; let b = '\\'; let h = '\x41'; c"),
            Ok(())
        );
        // A raw string inside an interpolation is still a string.
        assert_eq!(scan(r##"let t = `ok ${ #"sleep"# }`; t"##), Ok(()));
        assert_eq!(
            scan(r##"let t = `ok ${ #"a"#; sleep(1) }`"##)
                .unwrap_err()
                .symbol,
            "sleep"
        );
    }

    /// Backtick strings are literal in Rhai. `\` does not escape the closer,
    /// so these scripts really call `sleep`.
    #[test]
    fn backtick_backslash_does_not_hide_sleep() {
        let cases = [
            "let s = `ok\\`; sleep(30); // `",
            "let s = `a\\`; sleep(1); let x = #\"`\"#; // \"",
        ];
        for code in cases {
            assert_eq!(sleep_invocations(code), 1, "{code:?}");
            assert_eq!(scan(code).unwrap_err().symbol, "sleep", "{code:?}");
            assert!(names(code).contains(&"sleep"), "{code:?}");
        }
    }

    /// Rhai ends a `//` comment at `\r` as well as `\n`. A lone `\r` is
    /// refused up front, and the call still runs in Rhai.
    #[test]
    fn carriage_return_ends_a_line_comment() {
        let code = "// comment\rsleep(30)";
        assert_eq!(sleep_invocations(code), 1);
        assert_eq!(scan(code).unwrap_err().symbol, "<lone carriage return>");
    }

    /// A continued normal string (`\` + newline) must not shift the next call's line.
    #[test]
    fn escaped_newline_keeps_the_following_call_on_its_line() {
        // The semicolon keeps `sleep` a separate statement after the continued string.
        let code = "\"hello\\\nworld\";\nsleep(1)";
        assert_eq!(sleep_invocations(code), 1);
        let e = scan(code).unwrap_err();
        assert_eq!(e.symbol, "sleep");
        assert_eq!(e.line, 3);
        assert_eq!(e.line, token_line(code, "sleep"));
    }

    /// Generated scripts: a compile failure is impure, and a forbidden name
    /// the tokenizer emits in a clean token stream is impure too.
    ///
    /// `Engine::lex` by itself mis-reads `${ ... }` (the parser resumes the
    /// backtick string). Those scripts are covered by the explicit cases;
    /// the corpus only demands agreement where the lexer stream is clean.
    #[test]
    fn scanner_agrees_with_rhai_tokenizer() {
        let explicit = [
            r##"let s = #"a" b"#; sleep(30)"##,
            r###"let s = ##"hello #"# world"##; sleep(1)"###,
            r####"let s = ###"a " b # c ## d"###; http_get("u")"####,
            r##"let s = #"sleep(30); http_get("u")"#"##,
            "let s = \"unterminated",
            "let c = 'ab'",
            "let s = ##not",
            "let s = `ok\\`; sleep(30); // `",
            "let s = `a\\`; sleep(1); let x = #\"`\"#; // \"",
            "// comment\rsleep(30)",
            "\"hello\\\nworld\";\nsleep(1)",
            "let x = 1; /* sleep(30)",
            "",
            "let n = 1e5 + 0x1f; n",
            "let t = `ok ${ 1 }`; t",
            "`a ${ sleep(1) }`",
            "switch 1 { 1 => sleep(1), _ => 0 }",
            "fn hide() { sleep(1) }",
        ];
        for code in explicit {
            assert_tokenizer_agreement(code);
        }
        assert_eq!(scan("`a ${ sleep(1) }`").unwrap_err().symbol, "sleep");
        assert_eq!(sleep_invocations("`a ${ sleep(1) }`"), 1);
        assert_eq!(scan("fn hide() { sleep(1) }").unwrap_err().symbol, "sleep");
        assert_eq!(
            scan("switch 1 { 1 => sleep(1), _ => 0 }")
                .unwrap_err()
                .symbol,
            "sleep"
        );

        let pieces = [
            "",
            "sleep(1);",
            "let s=",
            "#\"",
            "\"",
            "`",
            "\\",
            "\r",
            "\n",
            "//",
            "/*",
            "#",
            "a",
            " ",
        ];
        for a in pieces {
            for b in pieces {
                for c in pieces {
                    assert_tokenizer_agreement(&format!("{a}{b}{c}"));
                }
            }
        }
    }

    /// Function bodies are read from the AST, not from a source span.
    /// These three inputs make a span re-parse point at the wrong text while
    /// Rhai still calls `sleep`.
    #[test]
    fn fn_body_is_not_reread_from_a_source_span() {
        let lone_cr = "/*\r\r0123456{ 1        }*/\n\nfn f() { sleep(1) }\nf()";
        assert_eq!(sleep_invocations(lone_cr), 1);
        assert_eq!(scan(lone_cr).unwrap_err().symbol, "<lone carriage return>");

        let spaces = format!("{}fn f(){{ sleep(1) }} f()", " ".repeat(70_000));
        assert_eq!(sleep_invocations(&spaces), 1);
        assert_eq!(scan(&spaces).unwrap_err().symbol, "<position overflow>");

        let newlines = format!("{}fn f(){{ sleep(1) }} f()", "\n".repeat(70_000));
        assert_eq!(sleep_invocations(&newlines), 1);
        assert_eq!(scan(&newlines).unwrap_err().symbol, "<position overflow>");
    }

    #[test]
    fn closures_this_and_quoted_map_keys_are_pure() {
        assert_eq!(scan("let arr = [1, 2, 3]; arr.map(|x| x * 2)"), Ok(()));
        assert_eq!(scan("fn f() { this }"), Ok(()));
        assert_eq!(scan(r#"#{"timestamp": 1}"#), Ok(()));
        // A bare key is still a name.
        assert_eq!(scan("#{ timestamp: 1 }").unwrap_err().symbol, "timestamp");
        // The compiler's curry of a capturing closure is not the script's `curry`.
        assert_eq!(scan("let y = 1; let f = |x| x + y; f"), Ok(()));
        assert_eq!(
            scan("let f = |x| x; curry(f, 1)").unwrap_err().symbol,
            "curry"
        );
    }

    /// `Stmt::walk` does not enter a `break` value. `return` and `throw` are
    /// walked again explicitly so they cannot regress the same way.
    #[test]
    fn break_return_and_throw_values_are_visible() {
        let break_sleep = "loop { break sleep(1); }";
        assert_eq!(sleep_invocations(break_sleep), 1);
        assert_eq!(scan(break_sleep).unwrap_err().symbol, "sleep");

        let return_sleep = "fn f() { return sleep(1); } f()";
        assert_eq!(sleep_invocations(return_sleep), 1);
        assert_eq!(scan(return_sleep).unwrap_err().symbol, "sleep");

        let throw_sleep = "fn f() { throw sleep(1); } f()";
        assert_eq!(sleep_invocations(throw_sleep), 1);
        assert_eq!(scan(throw_sleep).unwrap_err().symbol, "sleep");
    }

    #[test]
    fn string_function_pointers_are_impure() {
        for code in [
            r#"[30].map("sleep")"#,
            r#"[30].map("sl" + "eep")"#,
            r#"[30].filter("sleep")"#,
            r#"let n = "sleep"; [30].map(n)"#,
        ] {
            assert_eq!(
                scan(code).unwrap_err().symbol,
                "<non-literal function pointer>",
                "{code}"
            );
            assert_eq!(sleep_invocations(code), 1, "{code}");
        }
        // The closure body is visible, so the host call is the reason.
        assert_eq!(scan("[30].map(|x| sleep(x))").unwrap_err().symbol, "sleep");
        assert_eq!(scan(r#"Fn("sleep")"#).unwrap_err().symbol, "Fn");
        assert_eq!(
            scan(r#"let f = Fn("sl" + "eep"); f.call(1)"#)
                .unwrap_err()
                .symbol,
            "Fn"
        );
        assert_eq!(
            scan("let f = |x| x; curry(f, 1)").unwrap_err().symbol,
            "curry"
        );
        // A real closure is a visible body, not a name.
        assert_eq!(scan("[30].map(|x| x + 1)"), Ok(()));
        assert_eq!(scan("let y = 1; [30].map(|x| x + y)"), Ok(()));

        // The deprecated name overload shares a slot with a value overload,
        // and it calls the named function before falling back to a comparison.
        for code in [
            r#"[1].index_of("sleep")"#,
            r#"[1].index_of("sl" + "eep")"#,
            r#"let n = "sleep"; [1].index_of(n)"#,
            r#"[1].drain("sleep")"#,
            r#"let n = "sleep"; [1].drain(n)"#,
            r#"[1].retain("sleep")"#,
            r#"[1].retain("sl" + "eep")"#,
        ] {
            assert_eq!(
                scan(code).unwrap_err().symbol,
                "<non-literal function pointer>",
                "{code}"
            );
            assert_eq!(sleep_invocations(code), 1, "{code}");
        }
        // The value overloads stay pure.
        assert_eq!(scan("[1, 2, 3].index_of(2)"), Ok(()));
        assert_eq!(scan("[1, 2, 3].index_of(2, 1)"), Ok(()));
        assert_eq!(scan("[1, 2, 3].drain(0..2)"), Ok(()));
        assert_eq!(scan("[1, 2, 3].drain(0..=1)"), Ok(()));
        assert_eq!(scan("[1, 2, 3].drain(0, 2)"), Ok(()));
        assert_eq!(scan("[1, 2, 3].retain(1..3)"), Ok(()));
        assert_eq!(scan(r#"debug("hello")"#), Ok(()));
        assert_eq!(scan(r#"to_debug("hello")"#), Ok(()));
    }

    #[test]
    fn every_registered_fnptr_parameter_is_in_the_scanner_set() {
        let fnptr = std::any::TypeId::of::<rhai::FnPtr>();
        let registered = scripting_engine().collect_fn_metadata(
            None,
            |info| {
                let takes_fnptr = info.metadata.param_types.contains(&fnptr);
                takes_fnptr.then(|| info.metadata.name.to_string())
            },
            true,
        );
        let checked = fnptr_overloads();
        assert!(!registered.is_empty());
        for name in &registered {
            assert!(
                checked.contains_key(name.as_str()),
                "{name} takes FnPtr but the scanner does not check it"
            );
        }
        for required in [
            "map",
            "filter",
            "reduce",
            "reduce_rev",
            "some",
            "all",
            "find",
            "find_map",
            "retain",
            "drain",
            "sort",
            "dedup",
            "index_of",
            "zip",
            "for_each",
        ] {
            assert!(
                registered.iter().any(|name| name == required),
                "{required} is not registered with an FnPtr parameter"
            );
        }

        // A string parameter sitting at the same index as an `FnPtr` parameter
        // is either a function name (the deprecated API) or a printed value
        // (`debug`, `to_debug`). A new one has to be classified before the
        // scanner will build.
        let text = std::any::TypeId::of::<rhai::ImmutableString>();
        let mut shared: Vec<String> = Vec::new();
        let metas = scripting_engine().collect_fn_metadata(
            None,
            |info| {
                Some((
                    info.metadata.name.to_string(),
                    info.metadata.param_types.clone(),
                ))
            },
            true,
        );
        let mut names: Vec<&str> = metas.iter().map(|(name, _)| name.as_str()).collect();
        names.sort_unstable();
        names.dedup();
        for name in names {
            let overs: Vec<_> = metas.iter().filter(|(n, _)| n == name).collect();
            let mut indexes = Vec::new();
            for (_, types) in &overs {
                for (index, ty) in types.iter().enumerate() {
                    if *ty == fnptr {
                        indexes.push((types.len(), index));
                    }
                }
            }
            indexes.sort_unstable();
            indexes.dedup();
            let shares = indexes.iter().any(|(arity, index)| {
                overs.iter().any(|(_, types)| {
                    types.len() == *arity && types.get(*index).copied() == Some(text)
                })
            });
            if shares {
                shared.push(name.to_string());
            }
        }
        shared.sort();
        let mut expected: Vec<&str> = STRING_NAME_ALIASES
            .iter()
            .copied()
            .chain(["debug", "to_debug"])
            .collect();
        expected.sort_unstable();
        assert_eq!(shared, expected);
    }

    /// `internals` is not covered by semver. The pin and the lock must stay
    /// on the release whose `AST::walk` was audited.
    #[test]
    fn rhai_is_pinned_to_the_audited_release() {
        let manifest = include_str!("../Cargo.toml");
        assert!(
            manifest.contains("version = \"=1.26.1\""),
            "re-audit AST::walk before changing the rhai pin"
        );
    }

    /// The lockfile is not part of the published crate. This only compiles
    /// inside the noetl/tools workspace (`build.rs` sets `noetl_workspace`).
    #[cfg(noetl_workspace)]
    #[test]
    fn resolved_rhai_in_the_workspace_lock_is_audited() {
        let lock = include_str!("../../Cargo.lock");
        let mut saw_rhai = false;
        let mut version = None;
        for line in lock.lines() {
            let line = line.trim();
            if line == "name = \"rhai\"" {
                saw_rhai = true;
            } else if saw_rhai {
                if let Some(rest) = line.strip_prefix("version = \"") {
                    version = Some(rest.trim_end_matches('"').to_string());
                    break;
                }
            } else if line.starts_with("name = ") {
                saw_rhai = false;
            }
        }
        assert_eq!(version.as_deref(), Some("1.26.1"));
    }

    fn assert_tokenizer_agreement(code: &str) {
        let engine = scripting_engine();
        let compiled = engine.compile(code).is_ok();
        if let Some(guard) = position_guard(code) {
            assert_eq!(
                scan(code).err().map(|e| e.symbol),
                Some(guard.symbol),
                "{code:?}"
            );
            return;
        }
        let scanned = scan(code);
        if !compiled {
            assert!(
                scanned.is_err(),
                "Rhai rejected the script but scan accepted it: {code:?}"
            );
            return;
        }
        match forbidden_token_in_clean_lex(code) {
            Some(name) => assert_eq!(
                scanned.err().map(|e| e.symbol),
                Some(name),
                "tokenizer saw a host name scan missed: {code:?}"
            ),
            // A clean token stream with no host name must not be rejected.
            // A stream that contains a lex error is not compared here: bare
            // `Engine::lex` does not resume backtick text after `${ ... }`,
            // while `Engine::compile` does.
            None if lex_is_clean(code) => assert!(
                scanned.is_ok(),
                "tokenizer saw no host name but scan rejected {code:?}: {scanned:?}"
            ),
            None => {}
        }
    }

    fn lex_is_clean(code: &str) -> bool {
        let engine = scripting_engine();
        let inputs = [code];
        let (tokens, _) = engine.lex(&inputs);
        for (token, _) in tokens {
            if matches!(token, Token::EOF) {
                return true;
            }
            if matches!(token, Token::LexError(_)) {
                return false;
            }
        }
        true
    }

    /// First forbidden name in a token stream that has no [`Token::LexError`].
    /// `None` when the lexer reports an error (the parser may still accept
    /// backtick interpolation, which `Engine::lex` does not resume on its own).
    fn forbidden_token_in_clean_lex(code: &str) -> Option<String> {
        let engine = scripting_engine();
        let inputs = [code];
        let (tokens, _) = engine.lex(&inputs);
        let mut hit = None;
        for (token, _) in tokens {
            if matches!(token, Token::EOF) {
                break;
            }
            if matches!(token, Token::LexError(_)) {
                return None;
            }
            if hit.is_none() {
                if let Some(name) = token_name(&token) {
                    if is_forbidden(name) {
                        hit = Some(name.to_string());
                    }
                }
            }
        }
        hit
    }

    fn sleep_invocations(code: &str) -> usize {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        let hits = Arc::new(AtomicUsize::new(0));
        let counted = hits.clone();
        let mut engine = scripting_engine();
        engine.register_fn("sleep", move |_: i64| {
            counted.fetch_add(1, Ordering::SeqCst);
        });
        let _ = engine.eval::<rhai::Dynamic>(code);
        hits.load(Ordering::SeqCst)
    }

    fn token_line(code: &str, want: &str) -> usize {
        let engine = scripting_engine();
        let inputs = [code];
        let (tokens, _) = engine.lex(&inputs);
        for (token, pos) in tokens {
            if matches!(token, Token::EOF) {
                break;
            }
            if token_name(&token) == Some(want) {
                return pos.line().unwrap_or(1);
            }
        }
        panic!("tokenizer did not yield {want} in {code:?}");
    }
}
