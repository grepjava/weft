//! Compact UTF-8 JSON for exact Python builtins. Return None when a caller
//! needs its normal encoder, including when it needs to filter a key.

use pyo3_ffi::*;

use crate::py::{self, PResult, PyRef};

// Bound speculative work, including cyclic input. Larger responses still
// work through the caller's normal path.
const MAX_BYTES: usize = 1 << 20;
const MAX_DEPTH: usize = 8;

pub unsafe fn encode(value: *mut PyObject, excluded_prefix: &[u8]) -> PResult<PyRef> {
    let mut out = Vec::with_capacity(128);
    unsafe {
        match append(&mut out, value, excluded_prefix, 0) {
            Ok(true) if out.len() <= MAX_BYTES => py::bytes(&out),
            Ok(_) => Ok(py::none()),
            // A lone surrogate may be part of a value the caller filters.
            Err(_) if PyErr_ExceptionMatches(PyExc_UnicodeEncodeError) != 0 => {
                PyErr_Clear();
                Ok(py::none())
            }
            Err(err) => Err(err),
        }
    }
}

fn quote(out: &mut Vec<u8>, text: &[u8]) -> bool {
    if text.len() > MAX_BYTES.saturating_sub(out.len()) {
        return false;
    }
    const HEX: &[u8] = b"0123456789abcdef";
    out.push(b'"');
    let mut start = 0;
    for (i, &b) in text.iter().enumerate() {
        if b >= 32 && b != b'"' && b != b'\\' {
            continue;
        }
        out.extend_from_slice(&text[start..i]);
        out.push(b'\\');
        match b {
            b'"' | b'\\' => out.push(b),
            8 => out.push(b'b'),
            9 => out.push(b't'),
            10 => out.push(b'n'),
            12 => out.push(b'f'),
            13 => out.push(b'r'),
            _ => out.extend_from_slice(&[
                b'u',
                b'0',
                b'0',
                HEX[(b >> 4) as usize],
                HEX[(b & 15) as usize],
            ]),
        }
        if out.len() > MAX_BYTES {
            return false;
        }
        start = i + 1;
    }
    out.extend_from_slice(&text[start..]);
    out.push(b'"');
    true
}

// While holding the GIL, iteration only touches exact builtins and never
// calls user-defined conversions. On free-threaded builds take a private
// snapshot of each container before borrowing any keys or values.
unsafe fn append(
    out: &mut Vec<u8>,
    value: *mut PyObject,
    prefix: &[u8],
    depth: usize,
) -> PResult<bool> {
    unsafe {
        if out.len() >= MAX_BYTES {
            return Ok(false);
        }
        if py::is_none(value) {
            out.extend_from_slice(b"null");
        } else if value == Py_True() {
            out.extend_from_slice(b"true");
        } else if value == Py_False() {
            out.extend_from_slice(b"false");
        } else if PyUnicode_CheckExact(value) != 0 {
            return Ok(quote(out, py::str_view(value)?));
        } else if PyLong_CheckExact(value) != 0 {
            let mut overflow = 0;
            let number = PyLong_AsLongLongAndOverflow(value, &mut overflow);
            if overflow != 0 {
                return Ok(false);
            }
            out.extend_from_slice(itoa::Buffer::new().format(number).as_bytes());
        } else if PyFloat_CheckExact(value) != 0 {
            if !py::f64_arg(value)?.is_finite() {
                return Ok(false);
            }
            // Match Python's exponent notation and signed zero exactly.
            let repr = PyRef::own(PyObject_Repr(value))?;
            out.extend_from_slice(py::str_view(repr.ptr())?);
        } else if depth >= MAX_DEPTH {
            return Ok(false);
        } else if PyDict_CheckExact(value) != 0 {
            #[cfg(not(Py_GIL_DISABLED))]
            let entries = {
                let mut pos = 0;
                std::iter::from_fn(move || {
                    let (mut key, mut item) = (std::ptr::null_mut(), std::ptr::null_mut());
                    (PyDict_Next(value, &mut pos, &mut key, &mut item) != 0).then_some((key, item))
                })
            };
            // PyDict_Items snapshots the pairs without rehashing or comparing
            // arbitrary keys. PyDict_Next requires locking on shared dicts.
            #[cfg(Py_GIL_DISABLED)]
            let pairs = PyRef::own(PyDict_Items(value))?;
            #[cfg(Py_GIL_DISABLED)]
            let entries = (0..PyList_GET_SIZE(pairs.ptr())).map(|i| {
                let pair = PyList_GET_ITEM(pairs.ptr(), i);
                (PyTuple_GET_ITEM(pair, 0), PyTuple_GET_ITEM(pair, 1))
            });
            out.push(b'{');
            for (i, (key, item)) in entries.enumerate() {
                if PyUnicode_CheckExact(key) == 0 {
                    return Ok(false);
                }
                let text = py::str_view(key)?;
                if i != 0 {
                    out.push(b',');
                }
                if text.starts_with(prefix) || !quote(out, text) {
                    return Ok(false);
                }
                out.push(b':');
                if !append(out, item, prefix, depth + 1)? {
                    return Ok(false);
                }
            }
            out.push(b'}');
        } else if PyList_CheckExact(value) != 0 {
            #[cfg(Py_GIL_DISABLED)]
            let snapshot = PyRef::own(PyList_AsTuple(value))?;
            #[cfg(Py_GIL_DISABLED)]
            let size = PyTuple_GET_SIZE(snapshot.ptr());
            #[cfg(not(Py_GIL_DISABLED))]
            let size = PyList_GET_SIZE(value);
            out.push(b'[');
            for i in 0..size {
                if i != 0 {
                    out.push(b',');
                }
                #[cfg(Py_GIL_DISABLED)]
                let item = PyTuple_GET_ITEM(snapshot.ptr(), i);
                #[cfg(not(Py_GIL_DISABLED))]
                let item = PyList_GET_ITEM(value, i);
                if !append(out, item, prefix, depth + 1)? {
                    return Ok(false);
                }
            }
            out.push(b']');
        } else {
            return Ok(false);
        }
        Ok(true)
    }
}
