//! lounge-js: design document functions in QuickJS (CouchDB 3.4+ uses QuickJS too).
//!
//! A [`Js`] is one QuickJS runtime and context, with a memory limit and a time limit per call,
//! holding the functions of one design document. It provides what CouchDB's query server
//! gives map, reduce, validation and filter functions (`share/server/*.js`): `emit`, `sum`,
//! `log`, `toJSON`, `isArray`, `getRow`-free reduce semantics, and `require` for CommonJS
//! modules kept in the design document (`views.lib`). Values cross as JSON text.
//!
//! A `Js` is not `Send`: make one where it is used (an indexer, a request).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rquickjs::{Context, Function, Runtime};

/// The prelude: CouchDB's view environment and the entry points Rust calls.
const PRELUDE: &str = r#"
var __emits = null, __logs = [], __fns = [], __ddoc = {}, __modules = {};
function emit(k, v) {
  if (__emits === null) throw new Error("emit() outside a map function");
  __emits.push([k === undefined ? null : k, v === undefined ? null : v]);
}
function sum(a) { var s = 0; for (var i = 0; i < a.length; i++) s += a[i]; return s; }
function log(m) { __logs.push(typeof m === "string" ? m : JSON.stringify(m)); }
function isArray(a) { return Array.isArray(a); }
function toJSON(o) { return JSON.stringify(o); }
function require(path, base) {
  // CommonJS modules stored in the design document, relative to `base`
  // "./x" and "../x" from the requiring module's place; any other path from the design
  // document's root (util.js resolveModule)
  var relative = path.charAt(0) === ".";
  var parts = (base && relative ? base.split("/").slice(0, -1) : []).concat(path.split("/"));
  var stack = [];
  for (var i = 0; i < parts.length; i++) {
    if (parts[i] === "" || parts[i] === ".") continue;
    if (parts[i] === "..") { if (!stack.length) throw new Error("require: invalid path " + path); stack.pop(); }
    else stack.push(parts[i]);
  }
  var id = stack.join("/");
  if (__modules[id]) return __modules[id].exports;
  var src = __ddoc;
  for (var j = 0; j < stack.length; j++) {
    if (src === undefined || src === null) break;
    src = src[stack[j]];
  }
  if (typeof src !== "string") throw new Error("require: module not found: " + path);
  var module = { id: id, exports: {} };
  __modules[id] = module;
  var f = eval("(function (module, exports, require) {" + src + "\n})");
  f(module, module.exports, function (p) { return require(p, id); });
  return module.exports;
}
function __set_ddoc(json) { __ddoc = JSON.parse(json); __modules = {}; }
function __compile(src) {
  var f;
  try {
    f = eval("(" + src + ")");
  } catch (e) {
    // "function (doc) {...};" with a statement's semicolon, maybe a comment after it
    var t = src, prev;
    do {
      prev = t;
      t = t.replace(/\s+$/, "").replace(/;$/, "").replace(/\/\*[\s\S]*?\*\/$/, "").replace(/\/\/[^\n]*$/, "");
    } while (t !== prev);
    if (t === src) throw e;
    f = eval("(" + t + ")");
  }
  if (typeof f !== "function") throw new Error("expression does not eval to a function: " + src.slice(0, 80));
  __fns.push(f);
  return __fns.length - 1;
}
function __freeze(o) {
  if (o !== null && typeof o === "object" && !Object.isFrozen(o)) {
    Object.freeze(o);
    for (var k in o) __freeze(o[k]);
  }
  return o;
}
function __map(ids, docjson) {
  // one sealed document for every function, as CouchDB's views.js (recursivelySeal)
  return __run_map(ids, __freeze(JSON.parse(docjson)));
}
// a large document: its top-level members parsed when first read (__member(i) gives the
// i-th member's JSON), each sealed; the document itself sealed, its members read-only
function __map_lazy(ids, keys) {
  return __run_map(ids, __lazy_doc(keys));
}
function __lazy_doc(keys) {
  var doc = {};
  keys.forEach(function (k, i) {
    var done = false, v;
    Object.defineProperty(doc, k, {
      enumerable: true,
      get: function () {
        if (!done) { v = __freeze(JSON.parse(__member(i))); done = true; }
        return v;
      }
    });
  });
  return Object.freeze(doc);
}
function __run_map(ids, doc) {
  var out = [];
  for (var i = 0; i < ids.length; i++) {
    __emits = [];
    try { __fns[ids[i]](doc); out.push(__emits); }
    catch (e) { out.push({ error: String(e && e.message || e) }); }
  }
  __emits = null;
  return JSON.stringify(out);
}
// views.js runReduce/handleViewError: a reduce that throws gives null (and a log line),
// unless the error is fatal_error, ["fatal", ...] or the engine's own (memory, time)
function __reduce(id, keysjson, valuesjson, rereduce) {
  var r;
  try {
    r = __fns[id](JSON.parse(keysjson), JSON.parse(valuesjson), rereduce);
  } catch (err) {
    if (err == "fatal_error") throw new Error("map_runtime_error: function raised 'fatal_error'");
    if (Array.isArray(err) && err[0] == "fatal") throw new Error(String(err[1]) + ": " + String(err[2]));
    if (err && err.name == "InternalError") throw err;
    log("function raised exception " + (err && err.message ? err.toString() : JSON.stringify(err)));
    r = null;
  }
  return JSON.stringify(r === undefined ? null : r);
}
function __validate(id, n, o, u, s) {
  try { __fns[id](JSON.parse(n), JSON.parse(o), JSON.parse(u), JSON.parse(s)); return "{}"; }
  catch (e) {
    if (e && e.forbidden) return JSON.stringify({ forbidden: String(e.forbidden) });
    if (e && e.unauthorized) return JSON.stringify({ unauthorized: String(e.unauthorized) });
    return JSON.stringify({ error: String(e && e.message || e) });
  }
}
// render.js runUpdate: [doc, response]; a string response is {body: string}
function __update(id, d, r) {
  var req = JSON.parse(r);
  try {
    if (req.method == "GET") throw ["error", "method_not_allowed", "Update functions do not allow GET"];
    var out = __fns[id].call(__ddoc, JSON.parse(d), req);
    var resp = out && out[1];
    if (typeof resp === "string") resp = { body: resp };
    else if (resp === null || typeof resp !== "object" || Array.isArray(resp))
      throw ["error", "render_error", "undefined response from update function"];
    return JSON.stringify({ up: [out[0] === undefined ? null : out[0], resp] });
  } catch (e) {
    if (Array.isArray(e) && (e[0] == "error" || e[0] == "fatal")) return JSON.stringify({ thrown: [String(e[1]), String(e[2])] });
    if (e && e.error && e.reason) return JSON.stringify({ thrown: [String(e.error), String(e.reason)] });
    var msg = "function raised error: " + (e && e.message ? e.toString() : JSON.stringify(e)) + " \nstacktrace: " + (e && e.stack);
    log(msg);
    return JSON.stringify({ thrown: ["render_error", msg] });
  }
}
// search index functions: CouchDB's dreyfus.js (`index(name, value, options)`) and
// nouveau.js (`index(type, name, value, options)`), with their checks
var __index_out = null, __index_kind = "search";
function index(a, b, c, d) {
  if (__index_out === null) throw new Error("index() outside an index function");
  if (__index_kind === "search") {
    if (typeof a !== "string") throw { name: "TypeError", message: "name must be a string not " + typeof a };
    if (a.substring(0, 1) === "_") throw { name: "ReservedName", message: "name must not start with an underscore" };
    if (typeof b !== "string" && typeof b !== "number" && typeof b !== "boolean")
      throw { name: "TypeError", message: "value must be a string, a number or boolean not " + typeof b };
    if (c && typeof c !== "object") throw { name: "TypeError", message: "options must be an object not " + typeof c };
    __index_out.push([a, b, c || {}]);
    return;
  }
  var assertType = function (n, e, v) {
    if (typeof v !== e) throw { name: "TypeError", message: "type of " + n + " must be a " + e + " not " + typeof v };
  };
  assertType("type", "string", a);
  assertType("name", "string", b);
  if (b.substring(0, 1) === "_") throw { name: "ReservedName", message: "name must not start with an underscore" };
  var o = d || {};
  switch (a) {
    case "double": case "string":
      assertType("value", a == "double" ? "number" : "string", c);
      __index_out.push({ "@type": a, name: b, value: c, store: o.store, facet: o.facet });
      break;
    case "text":
      assertType("value", "string", c);
      __index_out.push({ "@type": a, name: b, value: c, store: o.store });
      break;
    case "stored":
      if (typeof c != "number" && typeof c != "string") throw { name: "TypeError", message: "type of " + c + " must be a string or number" };
      __index_out.push({ "@type": a, name: b, value: c });
      break;
    default:
      throw { name: "TypeError", message: a + " not supported" };
  }
}
function __index_doc(ids, docjson, kind) {
  return __index_run(ids, __freeze(JSON.parse(docjson)), kind);
}
function __index_lazy(ids, keys, kind) {
  return __index_run(ids, __lazy_doc(keys), kind);
}
function __index_run(ids, doc, kind) {
  __index_kind = kind;
  var out = [];
  for (var i = 0; i < ids.length; i++) {
    __index_out = [];
    try { __fns[ids[i]](doc); out.push(__index_out); }
    catch (e) {
      if (e && e.name == "InternalError") { __index_out = null; throw e; }
      var m = e && e.message ? (e.name ? e.name + ": " : "") + e.message : JSON.stringify(e);
      log("function raised exception " + m + " with doc._id " + doc._id);
      out.push({ error: String(m) });
    }
  }
  __index_out = null;
  return JSON.stringify(out);
}
// a function of one value (a change hook's transform): its result as JSON, null for none;
// what it throws, as {"error"}
function __call1(id, a) {
  try { var r = __fns[id](JSON.parse(a)); return JSON.stringify({ ok: r === undefined ? null : r }); }
  catch (e) { return JSON.stringify({ error: String(e && e.message || e) }); }
}
function __filter(id, d, r) { return __fns[id](JSON.parse(d), JSON.parse(r)) ? true : false; }
function __logs_take() { var l = __logs; __logs = []; return JSON.stringify(l); }
"#;

/// What render.js (CouchDB's, unchanged) needs of the query server around it: its answers
/// (`respond`) are collected, a list's rows come from a queue filled before the call
/// (`readline`), and show and list functions see `provides`, `registerType`, `start`, `send`
/// and `getRow` as globals, as loop.js gives them.
const RENDER_GLUE: &str = r#"
var __out = [], __rows = [], __row_at = 0;
function respond(o) { __out.push(o); }
function readline() {
  if (__row_at < __rows.length) return JSON.stringify(["list_row", __rows[__row_at++]]);
  return JSON.stringify(["list_end"]);
}
function errstr(e) { return e && e.toString ? e.toString() : String(e); }
var provides = Mime.provides, registerType = Mime.registerType;
var start = Render.start, send = Render.send, getRow = Render.getRow;
function __thrown(e) {
  if (Array.isArray(e) && (e[0] == "error" || e[0] == "fatal")) return JSON.stringify({ thrown: [String(e[1]), String(e[2])] });
  if (e && e.error && e.reason) return JSON.stringify({ thrown: [String(e.error), String(e.reason)] });
  return JSON.stringify({ thrown: ["render_error", "function raised error: " + errstr(e)] });
}
function __show(id, d, r) {
  __out = [];
  try { Render.show(__fns[id], __ddoc, [JSON.parse(d), JSON.parse(r)]); }
  catch (e) { return __thrown(e); }
  return JSON.stringify({ out: __out });
}
function __list(id, head, rows, r) {
  __out = []; __rows = JSON.parse(rows); __row_at = 0;
  try { Render.list(__fns[id], __ddoc, [JSON.parse(head), JSON.parse(r)]); }
  catch (e) { return __thrown(e); }
  finally { __rows = []; }
  return JSON.stringify({ out: __out });
}
"#;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// A function does not compile or throws.
    #[error("{0}")]
    Script(String),
    #[error("timed out")]
    Timeout,
    /// `validate_doc_update` threw `{forbidden: ...}`.
    #[error("forbidden: {0}")]
    Forbidden(String),
    /// `validate_doc_update` threw `{unauthorized: ...}`.
    #[error("unauthorized: {0}")]
    Unauthorized(String),
    /// A render function threw `["error", name, reason]` (or `{error, reason}`), or failed:
    /// `render_error`.
    #[error("{0}: {1}")]
    Thrown(String, String),
}

/// What one map function emitted for a document (`[key, value]` pairs), or why it failed.
pub type MapResult = Result<Vec<(serde_json::Value, serde_json::Value)>, String>;

/// A compiled function.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct FnId(u32);

/// One QuickJS context with a design document's functions.
pub struct Js {
    _rt: Runtime,
    ctx: Context,
    deadline: Arc<AtomicU64>,
    epoch: Instant,
    timeout: Duration,
    /// The runtime's memory limit now.
    memory_limit: std::cell::Cell<usize>,
    /// The members of the document [`Js::map_lazy`] runs on, each giving its JSON when read.
    lazy: Lazy,
    /// How many of them the last [`Js::map_lazy`] read.
    lazy_reads: std::rc::Rc<std::cell::Cell<usize>>,
}

/// A document's members, each a function giving its JSON.
type Lazy = std::rc::Rc<std::cell::RefCell<Vec<Member>>>;

/// A member of a document, giving its JSON when the map functions first read it.
pub type Member = Box<dyn Fn() -> String>;

/// The most memory a context is given for a large document (2 GiB).
pub const MAX_MEMORY: usize = 2 << 30;

impl Js {
    /// A context with a memory limit (bytes) and a time limit per call.
    pub fn new(memory_limit: usize, timeout: Duration) -> Result<Js, Error> {
        let rt = Runtime::new().map_err(|e| Error::Script(e.to_string()))?;
        rt.set_memory_limit(memory_limit);
        rt.set_max_stack_size(1 << 20);
        let deadline = Arc::new(AtomicU64::new(u64::MAX));
        let epoch = Instant::now();
        let d = deadline.clone();
        rt.set_interrupt_handler(Some(Box::new(move || {
            epoch.elapsed().as_millis() as u64 > d.load(Ordering::Relaxed)
        })));
        let ctx = Context::full(&rt).map_err(|e| Error::Script(e.to_string()))?;
        let js = Js {
            _rt: rt,
            ctx,
            deadline,
            epoch,
            timeout,
            memory_limit: std::cell::Cell::new(memory_limit),
            lazy: Default::default(),
            lazy_reads: Default::default(),
        };
        // a member's JSON, asked for by __map_lazy
        let (lazy, reads) = (js.lazy.clone(), js.lazy_reads.clone());
        js.run(|ctx| {
            let f = rquickjs::Function::new(ctx.clone(), move |i: u32| -> String {
                reads.set(reads.get() + 1);
                lazy.borrow()
                    .get(i as usize)
                    .map_or_else(|| "null".to_string(), |m| m())
            })?;
            ctx.globals().set("__member", f)
        })?;
        // sloppy mode, as CouchDB's query server runs functions (strict is rquickjs's default)
        js.run(|ctx| {
            let sloppy = || {
                let mut o = rquickjs::context::EvalOptions::default();
                o.strict = false;
                o
            };
            ctx.eval_with_options::<(), _>(PRELUDE, sloppy())?;
            ctx.eval_with_options::<(), _>(include_str!("couch/mimeparse.js"), sloppy())?;
            ctx.eval_with_options::<(), _>(include_str!("couch/render.js"), sloppy())?;
            ctx.eval_with_options::<(), _>(RENDER_GLUE, sloppy())
        })?;
        Ok(js)
    }

    /// Raises the memory limit to at least `bytes` (at most [`MAX_MEMORY`]): room for a large
    /// document.
    pub fn ensure_memory(&self, bytes: usize) {
        let want = bytes.min(MAX_MEMORY);
        if want > self.memory_limit.get() {
            self._rt.set_memory_limit(want);
            self.memory_limit.set(want);
        }
    }

    /// With CouchDB's defaults: 64 MiB, 5 s per call (`[query_server_config] os_process_timeout`).
    pub fn with_defaults() -> Result<Js, Error> {
        Js::new(64 << 20, Duration::from_secs(5))
    }

    fn run<R>(&self, f: impl FnOnce(&rquickjs::Ctx) -> rquickjs::Result<R>) -> Result<R, Error> {
        self.deadline.store(
            self.epoch.elapsed().as_millis() as u64 + self.timeout.as_millis() as u64,
            Ordering::Relaxed,
        );
        let r = self.ctx.with(|ctx| match f(&ctx) {
            Ok(v) => Ok(v),
            Err(rquickjs::Error::Exception) => {
                let e = ctx.catch();
                let msg = e
                    .as_exception()
                    .map(|x| x.message().unwrap_or_default())
                    .or_else(|| e.as_string().and_then(|s| s.to_string().ok()))
                    .unwrap_or_else(|| format!("{e:?}"));
                Err(Error::Script(msg))
            }
            Err(e) => Err(Error::Script(e.to_string())),
        });
        let late = self.epoch.elapsed().as_millis() as u64 > self.deadline.load(Ordering::Relaxed);
        self.deadline.store(u64::MAX, Ordering::Relaxed);
        match r {
            Err(Error::Script(m)) if late || m.contains("interrupted") => Err(Error::Timeout),
            r => r,
        }
    }

    fn call<A: for<'js> rquickjs::function::IntoArgs<'js>, R: for<'js> rquickjs::FromJs<'js>>(
        &self,
        name: &str,
        args: A,
    ) -> Result<R, Error> {
        self.run(|ctx| ctx.globals().get::<_, Function>(name)?.call::<A, R>(args))
    }

    /// Makes the design document (as JSON) available to `require`.
    pub fn set_ddoc(&self, ddoc_json: &str) -> Result<(), Error> {
        self.call("__set_ddoc", (ddoc_json.to_string(),))
    }

    /// Compiles a function from its source.
    pub fn compile(&self, src: &str) -> Result<FnId, Error> {
        let i: u32 = self.call("__compile", (src.to_string(),))?;
        Ok(FnId(i))
    }

    /// Runs map functions on a document: per function, the emitted `[key, value]` pairs (as
    /// JSON), or an error (the document is then left out of that view, as CouchDB does).
    pub fn map(&self, fns: &[FnId], doc_json: &str) -> Result<Vec<MapResult>, Error> {
        let ids: Vec<u32> = fns.iter().map(|f| f.0).collect();
        let out: String = self.call("__map", (ids, doc_json.to_string()))?;
        Self::map_results(&out)
    }

    /// [`Js::map`] on a document given by its top-level members, each turned into JSON and
    /// parsed only when a function reads it: a large document of which a map reads a little.
    /// The functions see the same sealed document (`Object.keys`, `JSON.stringify(doc)` and
    /// `in` too); a member read is parsed once.
    pub fn map_lazy(&self, fns: &[FnId], members: Vec<(String, Member)>) -> Result<Vec<MapResult>, Error> {
        let ids: Vec<u32> = fns.iter().map(|f| f.0).collect();
        let (keys, getters): (Vec<String>, Vec<Member>) = members.into_iter().unzip();
        *self.lazy.borrow_mut() = getters;
        self.lazy_reads.set(0);
        let out: Result<String, Error> = self.call("__map_lazy", (ids, keys));
        self.lazy.borrow_mut().clear();
        Self::map_results(&out?)
    }

    /// Runs search index functions (`kind`: `"search"` for `_search`'s `index(name, value,
    /// options)`, `"nouveau"` for `index(type, name, value, options)`) on a document: per
    /// function, what it indexed (JSON: `[name, value, options]` triples, or Nouveau's field
    /// objects), or the error it threw (the document is then left out, and logged).
    pub fn index_doc(
        &self,
        fns: &[FnId],
        doc_json: &str,
        kind: &str,
    ) -> Result<Vec<Result<Vec<serde_json::Value>, String>>, Error> {
        let ids: Vec<u32> = fns.iter().map(|f| f.0).collect();
        let out: String = self.call("__index_doc", (ids, doc_json.to_string(), kind.to_string()))?;
        Self::index_results(&out)
    }

    /// [`Js::index_doc`] on a document given by its top-level members, as [`Js::map_lazy`].
    pub fn index_lazy(
        &self,
        fns: &[FnId],
        members: Vec<(String, Member)>,
        kind: &str,
    ) -> Result<Vec<Result<Vec<serde_json::Value>, String>>, Error> {
        let ids: Vec<u32> = fns.iter().map(|f| f.0).collect();
        let (keys, getters): (Vec<String>, Vec<Member>) = members.into_iter().unzip();
        *self.lazy.borrow_mut() = getters;
        self.lazy_reads.set(0);
        let out: Result<String, Error> = self.call("__index_lazy", (ids, keys, kind.to_string()));
        self.lazy.borrow_mut().clear();
        Self::index_results(&out?)
    }

    fn index_results(out: &str) -> Result<Vec<Result<Vec<serde_json::Value>, String>>, Error> {
        let v: Vec<serde_json::Value> = serde_json::from_str(out).map_err(|e| Error::Script(e.to_string()))?;
        Ok(v.into_iter()
            .map(|r| match r {
                serde_json::Value::Array(list) => Ok(list),
                serde_json::Value::Object(o) => {
                    Err(o.get("error").and_then(|e| e.as_str()).unwrap_or("error").to_string())
                }
                _ => Err("bad index output".into()),
            })
            .collect())
    }

    /// Calls a function of one value (as JSON); its result (`null` for `undefined`), or the
    /// error it threw.
    pub fn call1(&self, f: FnId, arg_json: &str) -> Result<Result<serde_json::Value, String>, Error> {
        let out: String = self.call("__call1", (f.0, arg_json.to_string()))?;
        let v: serde_json::Value = serde_json::from_str(&out).map_err(|e| Error::Script(e.to_string()))?;
        Ok(match v.get("ok") {
            Some(r) => Ok(r.clone()),
            None => Err(v["error"].as_str().unwrap_or("error").to_string()),
        })
    }

    /// How many members the last [`Js::map_lazy`] read (a member read twice counts once).
    pub fn lazy_reads(&self) -> usize {
        self.lazy_reads.get()
    }

    fn map_results(out: &str) -> Result<Vec<MapResult>, Error> {
        let v: Vec<serde_json::Value> = serde_json::from_str(out).map_err(|e| Error::Script(e.to_string()))?;
        Ok(v.into_iter()
            .map(|r| match r {
                serde_json::Value::Array(pairs) => Ok(pairs
                    .into_iter()
                    .map(|p| match p {
                        serde_json::Value::Array(mut kv) if kv.len() == 2 => {
                            let v = kv.pop().expect("two");
                            (kv.pop().expect("two"), v)
                        }
                        other => (other, serde_json::Value::Null),
                    })
                    .collect()),
                serde_json::Value::Object(o) => {
                    Err(o.get("error").and_then(|e| e.as_str()).unwrap_or("error").to_string())
                }
                _ => Err("bad map output".into()),
            })
            .collect())
    }

    /// Runs a reduce (or rereduce) function.
    pub fn reduce(
        &self,
        f: FnId,
        keys: &serde_json::Value,
        values: &serde_json::Value,
        rereduce: bool,
    ) -> Result<serde_json::Value, Error> {
        let out: String = self.call("__reduce", (f.0, keys.to_string(), values.to_string(), rereduce))?;
        serde_json::from_str(&out).map_err(|e| Error::Script(e.to_string()))
    }

    /// Runs `validate_doc_update(newDoc, oldDoc, userCtx, secObj)`.
    pub fn validate(&self, f: FnId, new: &str, old: &str, user_ctx: &str, sec: &str) -> Result<(), Error> {
        let out: String = self.call(
            "__validate",
            (
                f.0,
                new.to_string(),
                old.to_string(),
                user_ctx.to_string(),
                sec.to_string(),
            ),
        )?;
        let v: serde_json::Value = serde_json::from_str(&out).map_err(|e| Error::Script(e.to_string()))?;
        let text = |k: &str| v.get(k).and_then(|x| x.as_str()).map(String::from);
        if let Some(m) = text("forbidden") {
            return Err(Error::Forbidden(m));
        }
        if let Some(m) = text("unauthorized") {
            return Err(Error::Unauthorized(m));
        }
        if let Some(m) = text("error") {
            return Err(Error::Script(m));
        }
        Ok(())
    }

    /// Runs an update function (`updates.<name>`, with the design document as `this`) on a
    /// document (`null` for none) and a request object: the document to save (`null` for
    /// none) and the response object (`{body}` for a string).
    pub fn update(&self, f: FnId, doc: &str, req: &str) -> Result<(serde_json::Value, serde_json::Value), Error> {
        let out: String = self.call("__update", (f.0, doc.to_string(), req.to_string()))?;
        let v: serde_json::Value = serde_json::from_str(&out).map_err(|e| Error::Script(e.to_string()))?;
        if let Some(serde_json::Value::Array(t)) = v.get("thrown") {
            let text = |i: usize| t.get(i).and_then(|x| x.as_str()).unwrap_or_default().to_string();
            return Err(Error::Thrown(text(0), text(1)));
        }
        match v.get("up") {
            Some(serde_json::Value::Array(p)) if p.len() == 2 => Ok((p[0].clone(), p[1].clone())),
            _ => Err(Error::Script("bad update output".into())),
        }
    }

    /// Runs a show function (`shows.<name>`) on a document (`null` for none) and a request
    /// object, as render.js runs it: the response object (`{body}` for a string).
    pub fn show(&self, f: FnId, doc: &str, req: &str) -> Result<serde_json::Value, Error> {
        let out = self.render_out(self.call("__show", (f.0, doc.to_string(), req.to_string()))?)?;
        match out.first().and_then(|o| o.as_array()) {
            Some(r) if r.len() == 2 && r[0] == "resp" => Ok(r[1].clone()),
            _ => Err(Error::Script("bad show output".into())),
        }
    }

    /// Runs a list function (`lists.<name>`) over a view's rows (`rows`: a JSON array) with
    /// its head and a request object: the response of `start()` (code, headers) and the text
    /// sent, all chunks together.
    pub fn list(&self, f: FnId, head: &str, rows: &str, req: &str) -> Result<(serde_json::Value, String), Error> {
        let out = self.render_out(self.call("__list", (f.0, head.to_string(), rows.to_string(), req.to_string()))?)?;
        let mut start = serde_json::Value::Object(Default::default());
        let mut body = String::new();
        for o in &out {
            let Some(r) = o.as_array() else { continue };
            // ["start", chunks, resp], ["chunks", chunks(, resp)], ["end", chunks(, resp)]:
            // CouchDB starts the response at the first text sent, with the headers given by
            // then (a start() after getRow() still counts while nothing was sent)
            if body.is_empty() {
                if let Some(resp @ serde_json::Value::Object(_)) = r.get(2) {
                    start = resp.clone();
                }
            }
            if let Some(serde_json::Value::Array(chunks)) = r.get(1) {
                for c in chunks {
                    match c {
                        serde_json::Value::String(t) => body.push_str(t),
                        other => body.push_str(&other.to_string()),
                    }
                }
            }
        }
        Ok((start, body))
    }

    fn render_out(&self, out: String) -> Result<Vec<serde_json::Value>, Error> {
        let v: serde_json::Value = serde_json::from_str(&out).map_err(|e| Error::Script(e.to_string()))?;
        if let Some(serde_json::Value::Array(t)) = v.get("thrown") {
            let text = |i: usize| t.get(i).and_then(|x| x.as_str()).unwrap_or_default().to_string();
            return Err(Error::Thrown(text(0), text(1)));
        }
        match v.get("out") {
            Some(serde_json::Value::Array(o)) => Ok(o.clone()),
            _ => Err(Error::Script("bad render output".into())),
        }
    }

    /// Runs a filter function on a document and a request object.
    pub fn filter(&self, f: FnId, doc: &str, req: &str) -> Result<bool, Error> {
        self.call("__filter", (f.0, doc.to_string(), req.to_string()))
    }

    /// The messages `log()` collected since the last call.
    pub fn take_logs(&self) -> Vec<String> {
        self.call::<_, String>("__logs_take", ())
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default()
    }
}
