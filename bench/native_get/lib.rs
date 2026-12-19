//! Experimental GET dispatcher. Python owns all callables and request objects.
//! The Rust index stores only offsets into the immutable Python plan table.
use std::collections::HashMap;

use pyo3::prelude::*;
use pyo3::types::{PyDict, PyMapping, PyTuple};

#[pyclass(frozen)]
struct GetIndex {
    literals: HashMap<String, usize>,
    prefixes: HashMap<String, usize>,
}

#[pymethods]
impl GetIndex {
    #[new]
    fn new(literals: HashMap<String, usize>, prefixes: HashMap<String, usize>) -> Self {
        Self { literals, prefixes }
    }

    /// Return an ASGI coroutine on a hit. A miss leaves the scope untouched.
    fn dispatch<'py>(
        &self,
        path: &str,
        plans: &Bound<'py, PyTuple>,
        scope: &Bound<'py, PyDict>,
        receive: &Bound<'py, PyAny>,
        send: &Bound<'py, PyAny>,
    ) -> PyResult<Option<Bound<'py, PyAny>>> {
        let (index, value) = if let Some(index) = self.literals.get(path) {
            (*index, None)
        } else if let Some((prefix, value)) = path.rsplit_once('/')
            && !value.is_empty()
            && let Some(index) = self.prefixes.get(prefix)
        {
            (*index, Some(value))
        } else {
            return Ok(None);
        };
        // A reserved slot protects an earlier unsupported route from a
        // later parameterized match. Never retry once dispatch has started.
        let plan = plans.get_item(index)?;
        if plan.is_none() {
            return Ok(None);
        }
        let plan = plan.cast::<PyTuple>()?;
        let metadata = plan.get_item(0)?;
        let params = PyDict::new(scope.py());
        if let Some(value) = value {
            params.set_item(plan.get_item(1)?, value)?;
        }
        scope.update(metadata.cast::<PyMapping>()?)?;
        scope.set_item(pyo3::intern!(scope.py(), "path_params"), params)?;
        plan.get_item(2)?.call1((scope, receive, send)).map(Some)
    }
}

/// Start an async function with zero arguments or one validated keyword.
/// On validation failure return the errors without invoking the endpoint.
#[pyfunction]
fn invoke<'py>(
    endpoint: &Bound<'py, PyAny>,
    binding: &Bound<'py, PyAny>,
    scope: &Bound<'py, PyDict>,
) -> PyResult<Bound<'py, PyAny>> {
    if binding.is_none() {
        return endpoint.call0();
    }
    let binding = binding.cast::<PyTuple>()?;
    let key = binding.get_item(0)?;
    let params = scope
        .as_any()
        .get_item(pyo3::intern!(scope.py(), "path_params"))?;
    let raw = params.get_item(&key)?;
    let kwargs = PyDict::new(scope.py());
    let result = binding.get_item(1)?.call1((raw, &kwargs))?;
    let errors = result.get_item(1)?;
    if errors.is_truthy()? {
        return Ok(errors);
    }
    kwargs.set_item(key, result.get_item(0)?)?;
    endpoint.call((), Some(&kwargs))
}

#[pymodule]
fn _get_plan(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<GetIndex>()?;
    m.add_function(wrap_pyfunction!(invoke, m)?)?;
    Ok(())
}
