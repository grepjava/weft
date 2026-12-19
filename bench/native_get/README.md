# Native GET experiment

The prototype measured a **7.7% increase** in mean throughput across three
small GET routes. It missed the 50% target for expanding the experiment.
The extension lives under `bench/` and Weft does not import or package it.

## What runs in Rust

The Python compiler builds an ordered table for a fixed FastAPI app. Rust
matches ASCII literals and paths ending in one string segment, creates
request-local path parameters, invokes the bound FastAPI field validator
and starts the Python endpoint. Weft's existing Rust encoder handles plain
JSON. Endpoints can also return a Starlette response directly.

FastAPI's application middleware stays in place. The prototype uses the
existing adapter's request, cleanup and exception handling. Unsupported
requests use the original router, including dependencies, response models,
mounted paths, active telemetry and methods other than GET. Register all
routes and wrappers before compiling and keep them fixed during the run.
This experiment does not measure native dependency solving or middleware.

## Reproduce on Linux

Start in the repository root with a release build of Weft and its test
dependencies in the active virtual environment. Build the separate PyO3
extension with the same interpreter.

```sh
PYO3_BUILD_EXTENSION_MODULE=1 PYO3_PYTHON="$(command -v python)" \
  cargo build --manifest-path bench/native_get/Cargo.toml --release --locked
cp bench/native_get/target/release/lib_get_plan.so bench/native_get/_get_plan.so
python -m pytest -q bench/native_get/parity.py
PYTHONHASHSEED=123 python -m bench.native_get
```

The baseline calls `accelerate(app)` followed by `index_routes(app)`. The
experiment compiles a second copy of the same app. Both use the default
telemetry configuration. The driver uses one worker and 256 persistent
HTTP/1.1 connections. Each run includes a one-second warmup followed by
three two-second samples per route. Clients check status, content length
and body. The driver runs both orders, indexed then native and native then
indexed. The table averages the two median rates for each route.

## Local results

CPython 3.15.3, FastAPI 0.168.1, Starlette 1.10.0, Linux, Core i9-12900KF.

| GET path | Indexed req/s | Native req/s | Change | Indexed CPU µs/req | Native CPU µs/req |
|---|---:|---:|---:|---:|---:|
| `/` | 45,019 | 46,177 | +2.6% | 20.45 | 19.87 |
| `/user/123` | 37,738 | 43,256 | +14.6% | 24.68 | 21.34 |
| `/json` | 44,782 | 47,964 | +7.1% | 20.52 | 19.11 |

The strongest improvement came from extracting a path parameter. Even
there, the change saved only 3.34 µs of CPU per request. The average here
weights the three routes equally. A real application's traffic mix, database
work and middleware will change the result.
