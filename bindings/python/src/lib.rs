use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use dimedb::{Limits, Options, Sink};
use dimedb_wasm::WasmConfig;
use dimedb_wasm::dynamic::{DynamicEngine, DynamicReply, DynamicSchema, parse_request_id};
use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyFloat, PyInt, PyList, PyNone, PyString};
use serde_json::{Map as JsonMap, Number as JsonNumber, Value as JsonValue};

fn py_to_json(obj: &Bound<'_, PyAny>) -> PyResult<JsonValue> {
    if obj.is_none() {
        return Ok(JsonValue::Null);
    }
    if obj.is_instance_of::<PyBool>() {
        return Ok(JsonValue::Bool(obj.extract::<bool>()?));
    }
    if obj.is_instance_of::<PyInt>() {
        if let Ok(u) = obj.extract::<u64>() {
            return Ok(JsonValue::Number(JsonNumber::from(u)));
        }
        if let Ok(i) = obj.extract::<i64>() {
            return Ok(JsonValue::Number(JsonNumber::from(i)));
        }
        // Large integer (e.g. u128 / i128): encode as decimal string, which
        // DynamicEngine's `as_u128` / `as_i128` / `parse_request_id` accept.
        let s: String = obj.str()?.extract()?;
        return Ok(JsonValue::String(s));
    }
    if obj.is_instance_of::<PyFloat>() {
        let f: f64 = obj.extract()?;
        let n = JsonNumber::from_f64(f)
            .ok_or_else(|| PyValueError::new_err("NaN and Infinity are not valid JSON numbers"))?;
        return Ok(JsonValue::Number(n));
    }
    if obj.is_instance_of::<PyString>() {
        return Ok(JsonValue::String(obj.extract::<String>()?));
    }
    if let Ok(list) = obj.downcast::<PyList>() {
        let mut out = Vec::with_capacity(list.len());
        for item in list.iter() {
            out.push(py_to_json(&item)?);
        }
        return Ok(JsonValue::Array(out));
    }
    if let Ok(dict) = obj.downcast::<PyDict>() {
        let mut map = JsonMap::with_capacity(dict.len());
        for (k, v) in dict.iter() {
            let key: String = k.extract().map_err(|_| {
                PyTypeError::new_err("JSON object keys must be strings")
            })?;
            map.insert(key, py_to_json(&v)?);
        }
        return Ok(JsonValue::Object(map));
    }
    Err(PyTypeError::new_err(format!(
        "unsupported value type for dimeDB: {}",
        obj.get_type().name()?
    )))
}

fn json_to_py(py: Python<'_>, val: &JsonValue) -> PyResult<PyObject> {
    match val {
        JsonValue::Null => Ok(PyNone::get(py).to_owned().into_any().unbind()),
        JsonValue::Bool(b) => Ok(PyBool::new(py, *b).to_owned().into_any().unbind()),
        JsonValue::Number(n) => {
            if let Some(u) = n.as_u64() {
                Ok(u.into_pyobject(py)?.into_any().unbind())
            } else if let Some(i) = n.as_i64() {
                Ok(i.into_pyobject(py)?.into_any().unbind())
            } else if let Some(f) = n.as_f64() {
                Ok(f.into_pyobject(py)?.into_any().unbind())
            } else {
                Ok(n.to_string().into_pyobject(py)?.into_any().unbind())
            }
        }
        JsonValue::String(s) => Ok(s.into_pyobject(py)?.into_any().unbind()),
        JsonValue::Array(arr) => {
            let list = PyList::empty(py);
            for item in arr {
                list.append(json_to_py(py, item)?)?;
            }
            Ok(list.into_any().unbind())
        }
        JsonValue::Object(map) => {
            let dict = PyDict::new(py);
            for (k, v) in map {
                dict.set_item(k, json_to_py(py, v)?)?;
            }
            Ok(dict.into_any().unbind())
        }
    }
}

fn parse_req_id(obj: &Bound<'_, PyAny>) -> PyResult<u128> {
    let val = py_to_json(obj)?;
    parse_request_id(&val).map_err(PyValueError::new_err)
}

struct PendingFuture {
    loop_obj: PyObject,
    future_obj: PyObject,
}

#[pyclass(name = "_NativeDimeDB")]
struct NativeDimeDB {
    inner: Arc<RwLock<Option<Arc<DynamicEngine>>>>,
    sink: RwLock<Option<Arc<dyn Sink<DynamicReply>>>>,
    pending: Arc<Mutex<HashMap<u64, PendingFuture>>>,
    next_tag: AtomicU64,
    dispatcher: Mutex<Option<JoinHandle<()>>>,
}

impl NativeDimeDB {
    fn engine(&self) -> PyResult<Arc<DynamicEngine>> {
        let guard = self
            .inner
            .read()
            .map_err(|_| PyRuntimeError::new_err("database lock poisoned"))?;
        guard
            .as_ref()
            .cloned()
            .ok_or_else(|| PyRuntimeError::new_err("database is closed"))
    }
}

#[pymethods]
impl NativeDimeDB {
    #[staticmethod]
    #[pyo3(signature = (
        dir,
        *,
        schema_path=None,
        schema_toml=None,
        lock_toml=None,
        wasm_path=None,
        wasm_bytes=None,
        log_size=None,
        retry_window_ms=None,
        lookup_window_ms=None,
        key_skew_ms=None,
        disk_limit=None,
        max_rows=None,
        max_request_ids=None,
        max_batch_ops=None,
        max_waiters=None,
        max_concurrent_lookups=None,
        fuel_per_check=None,
        max_memory_bytes=None,
        max_writes_per_check=None,
        max_write_bytes_per_check=None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn open(
        py: Python<'_>,
        dir: String,
        schema_path: Option<String>,
        schema_toml: Option<String>,
        lock_toml: Option<String>,
        wasm_path: Option<String>,
        wasm_bytes: Option<Vec<u8>>,
        log_size: Option<u64>,
        retry_window_ms: Option<u64>,
        lookup_window_ms: Option<u64>,
        key_skew_ms: Option<u64>,
        disk_limit: Option<u64>,
        max_rows: Option<u64>,
        max_request_ids: Option<u64>,
        max_batch_ops: Option<usize>,
        max_waiters: Option<usize>,
        max_concurrent_lookups: Option<usize>,
        fuel_per_check: Option<u64>,
        max_memory_bytes: Option<usize>,
        max_writes_per_check: Option<usize>,
        max_write_bytes_per_check: Option<usize>,
    ) -> PyResult<Self> {
        let schema = match (schema_path.as_deref(), schema_toml.as_deref()) {
            (Some(path), None) => {
                DynamicSchema::from_file(Path::new(path)).map_err(PyValueError::new_err)?
            }
            (None, Some(src)) => {
                let (s, _, _) = DynamicSchema::from_toml_with_lock(src, lock_toml.as_deref())
                    .map_err(PyValueError::new_err)?;
                s
            }
            (Some(_), Some(_)) => {
                return Err(PyValueError::new_err(
                    "specify either schema_path or schema_toml, not both",
                ));
            }
            (None, None) => {
                return Err(PyValueError::new_err(
                    "either schema_path or schema_toml is required",
                ));
            }
        };

        let wasm_owned = match (wasm_path.as_deref(), wasm_bytes) {
            (Some(path), None) => Some(std::fs::read(path).map_err(|e| {
                PyRuntimeError::new_err(format!("failed to read wasm file `{path}`: {e}"))
            })?),
            (None, Some(bytes)) => Some(bytes),
            (Some(_), Some(_)) => {
                return Err(PyValueError::new_err(
                    "specify either wasm_path or wasm_bytes, not both",
                ));
            }
            (None, None) => None,
        };

        let mut limits = Limits::default();
        if let Some(v) = retry_window_ms {
            limits.retry_window_ms = Some(v);
        }
        if let Some(v) = lookup_window_ms {
            limits.lookup_window_ms = Some(v);
        }
        if let Some(v) = key_skew_ms {
            limits.key_skew_ms = v;
        }
        if let Some(v) = max_rows {
            limits.max_rows = Some(v);
        }
        if let Some(v) = max_request_ids {
            limits.max_request_ids = Some(v);
        }
        if let Some(v) = max_batch_ops {
            limits.max_batch_ops = v;
        }
        if let Some(v) = max_waiters {
            limits.max_waiters = v;
        }

        let mut opts = Options::default();
        opts.limits = limits;
        if let Some(v) = log_size {
            opts.log_size = v;
        }
        if let Some(v) = disk_limit {
            opts.disk_limit = Some(v);
        }
        if let Some(v) = max_concurrent_lookups {
            opts.max_concurrent_lookups = v;
        }

        let mut wasm_cfg = WasmConfig::default();
        if let Some(v) = fuel_per_check {
            wasm_cfg.fuel_per_check = v;
        }
        if let Some(v) = max_memory_bytes {
            wasm_cfg.max_memory_bytes = v;
        }
        if let Some(v) = max_writes_per_check {
            wasm_cfg.max_writes_per_check = v;
        }
        if let Some(v) = max_write_bytes_per_check {
            wasm_cfg.max_write_bytes_per_check = v;
        }

        let engine = py
            .allow_threads(|| {
                DynamicEngine::open_with_rules(
                    Path::new(&dir),
                    schema,
                    wasm_owned.as_deref(),
                    opts,
                    wasm_cfg,
                )
            })
            .map_err(PyRuntimeError::new_err)?;

        let inner = Arc::new(RwLock::new(Some(Arc::new(engine))));
        let (sink, rx) = DynamicEngine::completions();
        let pending: Arc<Mutex<HashMap<u64, PendingFuture>>> =
            Arc::new(Mutex::new(HashMap::new()));

        let inner_bg = Arc::clone(&inner);
        let pending_bg = Arc::clone(&pending);
        let handle = thread::Builder::new()
            .name("dimedb-py-dispatch".into())
            .spawn(move || {
                while let Ok(first) = rx.recv() {
                    let mut batch = vec![first];
                    while batch.len() < 4096 {
                        match rx.try_recv() {
                            Ok(item) => batch.push(item),
                            Err(_) => break,
                        }
                    }
                    let engine_opt = inner_bg.read().ok().and_then(|g| g.clone());
                    let Some(engine) = engine_opt else {
                        break;
                    };
                    let decoded: Vec<(u64, JsonValue)> = batch
                        .into_iter()
                        .map(|(tag, outcome)| (tag, engine.outcome_to_json(outcome)))
                        .collect();

                    let mut waiters = Vec::with_capacity(decoded.len());
                    if let Ok(mut map) = pending_bg.lock() {
                        for (tag, val) in decoded {
                            if let Some(pf) = map.remove(&tag) {
                                waiters.push((pf, val));
                            }
                        }
                    }
                    if waiters.is_empty() {
                        continue;
                    }
                    Python::with_gil(|py| {
                        for (pf, val) in waiters {
                            let fut = pf.future_obj.bind(py);
                            let done = fut
                                .call_method0("done")
                                .and_then(|v| v.extract::<bool>())
                                .unwrap_or(true);
                            if done {
                                continue;
                            }
                            if let Ok(py_val) = json_to_py(py, &val)
                                && let Ok(set_result) = fut.getattr("set_result")
                            {
                                let _ = pf
                                    .loop_obj
                                    .bind(py)
                                    .call_method1("call_soon_threadsafe", (set_result, py_val));
                            }
                        }
                    });
                }
                // Fail any leftover pending futures if the engine closed while in-flight.
                let leftover: Vec<PendingFuture> = pending_bg
                    .lock()
                    .map(|mut m| m.drain().map(|(_, v)| v).collect())
                    .unwrap_or_default();
                if !leftover.is_empty() {
                    Python::with_gil(|py| {
                        for pf in leftover {
                            let fut = pf.future_obj.bind(py);
                            let done = fut
                                .call_method0("done")
                                .and_then(|v| v.extract::<bool>())
                                .unwrap_or(true);
                            if !done
                                && let Ok(set_exc) = fut.getattr("set_exception")
                            {
                                let err = PyRuntimeError::new_err("database is closed");
                                let _ = pf
                                    .loop_obj
                                    .bind(py)
                                    .call_method1("call_soon_threadsafe", (set_exc, err));
                            }
                        }
                    });
                }
            })
            .map_err(|e| PyRuntimeError::new_err(format!("failed to spawn dispatcher thread: {e}")))?;

        Ok(NativeDimeDB {
            inner,
            sink: RwLock::new(Some(sink)),
            pending,
            next_tag: AtomicU64::new(1),
            dispatcher: Mutex::new(Some(handle)),
        })
    }

    #[pyo3(signature = (command, request_id, args=None))]
    fn call(
        &self,
        py: Python<'_>,
        command: String,
        request_id: &Bound<'_, PyAny>,
        args: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<PyObject> {
        let req_id = parse_req_id(request_id)?;
        let args_json = match args {
            Some(a) if !a.is_none() => py_to_json(a)?,
            _ => JsonValue::Object(JsonMap::new()),
        };
        let engine = self.engine()?;
        let outcome = py
            .allow_threads(|| engine.call_json(&command, req_id, &args_json))
            .map_err(PyRuntimeError::new_err)?;
        json_to_py(py, &outcome)
    }

    #[pyo3(signature = (command, request_id, args, loop_obj, future_obj))]
    fn submit_future(
        &self,
        command: String,
        request_id: &Bound<'_, PyAny>,
        args: Option<&Bound<'_, PyAny>>,
        loop_obj: PyObject,
        future_obj: PyObject,
    ) -> PyResult<()> {
        let req_id = parse_req_id(request_id)?;
        let args_json = match args {
            Some(a) if !a.is_none() => py_to_json(a)?,
            _ => JsonValue::Object(JsonMap::new()),
        };
        let engine = self.engine()?;
        let sink = self
            .sink
            .read()
            .map_err(|_| PyRuntimeError::new_err("sink lock poisoned"))?
            .as_ref()
            .cloned()
            .ok_or_else(|| PyRuntimeError::new_err("database is closed"))?;

        let tag = self.next_tag.fetch_add(1, Ordering::Relaxed);
        self.pending
            .lock()
            .map_err(|_| PyRuntimeError::new_err("pending lock poisoned"))?
            .insert(
                tag,
                PendingFuture {
                    loop_obj,
                    future_obj,
                },
            );

        if let Err(e) = engine.submit_json(&command, req_id, &args_json, tag, &sink) {
            if let Ok(mut map) = self.pending.lock() {
                map.remove(&tag);
            }
            return Err(PyRuntimeError::new_err(e));
        }
        Ok(())
    }

    fn lookup(&self, py: Python<'_>, request_id: &Bound<'_, PyAny>) -> PyResult<PyObject> {
        let req_id = parse_req_id(request_id)?;
        let engine = self.engine()?;
        let res = py
            .allow_threads(|| engine.lookup_json(req_id))
            .map_err(PyRuntimeError::new_err)?;
        json_to_py(py, &res)
    }

    fn get(&self, py: Python<'_>, table: &str, key: &Bound<'_, PyAny>) -> PyResult<PyObject> {
        let key_json = py_to_json(key)?;
        let guard = self
            .inner
            .read()
            .map_err(|_| PyRuntimeError::new_err("database lock poisoned"))?;
        let engine = guard
            .as_ref()
            .ok_or_else(|| PyRuntimeError::new_err("database is closed"))?;
        let val = engine
            .get_json(table, &key_json)
            .map_err(PyRuntimeError::new_err)?;
        match val {
            Some(v) => json_to_py(py, &v),
            None => Ok(PyNone::get(py).to_owned().into_any().unbind()),
        }
    }

    #[pyo3(signature = (table, *, after=None, limit=0))]
    fn list(
        &self,
        py: Python<'_>,
        table: &str,
        after: Option<&Bound<'_, PyAny>>,
        limit: usize,
    ) -> PyResult<PyObject> {
        let after_json = match after {
            Some(a) if !a.is_none() => Some(py_to_json(a)?),
            _ => None,
        };
        let guard = self
            .inner
            .read()
            .map_err(|_| PyRuntimeError::new_err("database lock poisoned"))?;
        let engine = guard
            .as_ref()
            .ok_or_else(|| PyRuntimeError::new_err("database is closed"))?;
        let val = engine
            .list_json(table, after_json.as_ref(), limit)
            .map_err(PyRuntimeError::new_err)?;
        json_to_py(py, &val)
    }

    #[pyo3(signature = (table, field, value, *, limit=0))]
    fn find(
        &self,
        py: Python<'_>,
        table: &str,
        field: &str,
        value: &Bound<'_, PyAny>,
        limit: usize,
    ) -> PyResult<PyObject> {
        let val_json = py_to_json(value)?;
        let guard = self
            .inner
            .read()
            .map_err(|_| PyRuntimeError::new_err("database lock poisoned"))?;
        let engine = guard
            .as_ref()
            .ok_or_else(|| PyRuntimeError::new_err("database is closed"))?;
        let res = engine
            .find_json(table, field, &val_json, limit)
            .map_err(PyRuntimeError::new_err)?;
        json_to_py(py, &res)
    }

    fn hot_swap(&self, py: Python<'_>, wasm_bytes: Vec<u8>) -> PyResult<PyObject> {
        let engine = self.engine()?;
        let stats = py
            .allow_threads(|| engine.hot_swap(&wasm_bytes))
            .map_err(PyRuntimeError::new_err)?;
        let dict = PyDict::new(py);
        dict.set_item("compile_us", stats.compile_us)?;
        dict.set_item("instantiate_us", stats.instantiate_us)?;
        Ok(dict.into_any().unbind())
    }

    fn backup(&self, py: Python<'_>, target_dir: String) -> PyResult<PyObject> {
        let engine = self.engine()?;
        let copied = py
            .allow_threads(|| engine.backup(Path::new(&target_dir)))
            .map_err(PyRuntimeError::new_err)?;
        let dict = PyDict::new(py);
        dict.set_item("files", copied.files)?;
        dict.set_item("bytes", copied.bytes)?;
        Ok(dict.into_any().unbind())
    }

    fn published_seq(&self) -> PyResult<u64> {
        let engine = self.engine()?;
        Ok(engine.published_seq())
    }

    fn stats(&self, py: Python<'_>) -> PyResult<PyObject> {
        let engine = self.engine()?;
        let s = engine.stats();
        let dict = PyDict::new(py);
        dict.set_item("batches", s.batches)?;
        dict.set_item("changes", s.changes)?;
        Ok(dict.into_any().unbind())
    }

    fn is_stopped(&self) -> PyResult<bool> {
        let guard = self
            .inner
            .read()
            .map_err(|_| PyRuntimeError::new_err("database lock poisoned"))?;
        Ok(guard.as_ref().is_none_or(|e| e.is_stopped()))
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        let taken = {
            let mut guard = self
                .inner
                .write()
                .map_err(|_| PyRuntimeError::new_err("database lock poisoned"))?;
            guard.take()
        };
        if let Ok(mut s) = self.sink.write() {
            s.take();
        }
        let handle = self.dispatcher.lock().ok().and_then(|mut g| g.take());
        py.allow_threads(move || {
            let res = if let Some(mut arc) = taken {
                let deadline = Instant::now() + Duration::from_secs(5);
                loop {
                    match Arc::try_unwrap(arc) {
                        Ok(engine) => break engine.close(),
                        Err(still_shared) => {
                            if Instant::now() >= deadline {
                                drop(still_shared);
                                break Ok(());
                            }
                            arc = still_shared;
                            thread::sleep(Duration::from_millis(1));
                        }
                    }
                }
            } else {
                Ok(())
            };
            if let Some(h) = handle {
                let _ = h.join();
            }
            res
        })
        .map_err(PyRuntimeError::new_err)
    }
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<NativeDimeDB>()?;
    Ok(())
}
