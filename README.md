<div align="center">
  <img width="420" src="https://raw.githubusercontent.com/grepjava/weft/master/assets/weft-spectral-continuum.svg" alt="weft">
</div>

# Weft

Weft is an ASGI server for FastAPI, Starlette, Django and the rest, with WSGI
support for Flask and existing sync applications. ASGI is the primary and
recommended interface: Weft is written in Rust on Tokio and runs **inside the
Python thread that runs your application**, with no second runtime thread, no
queue between Rust and Python, and no handoff per request. The HTTP server and
asyncio share one thread, one event loop, and one wakeup.

## Quick start

If your ASGI application is named `app` in `app.py`, install Weft and run it
without changing your application code.

```sh
python -m pip install weft-server
weft app:app
```

For FastAPI, the [optional accelerator](#optional-fastapi-acceleration)
can reduce request processing time on eligible async routes. In a local
[three-route benchmark](#fastapi-throughput), it increased average throughput
from 19,180 to 36,768 requests per second with one worker.

To run multiple workers, choose a process or thread configuration.

```
weft app:app --workers 4
weft app:app --workers 4 --worker-mode thread     # free-threaded Python (3.14t)
```

You can also start Weft from Python with an existing application object.

```python
import weft

weft.run(app, host='0.0.0.0', port=8000)
```

HTTP/1.1, HTTP/2, HTTP/3, WebSocket and WebTransport. TLS, static files,
compression, a response cache, Prometheus, and IETF resumable uploads
(draft-ietf-httpbis-resumable-upload). ACME is left to Caddy.

**Further reading:** [ARCHITECTURE.md](https://github.com/grepjava/weft/blob/master/ARCHITECTURE.md) — how it is built.
[BENCHMARKS.md](https://github.com/grepjava/weft/blob/master/BENCHMARKS.md) — Weft, Peregrine and Granian on the-benchmarker
contract. [RELEASE.md](https://github.com/grepjava/weft/blob/master/RELEASE.md) — what changed. [bench/README.md](https://github.com/grepjava/weft/blob/master/bench/README.md)
— the closed-loop FastAPI matrix.

## How it works

* **Tokio is driven from asyncio's selector.** `WeftEventLoop` is a
  `SelectorEventLoop` whose selector is a Tokio `LocalRuntime`. Every
  `select()` runs the runtime until a Python-side file descriptor is ready, a
  timer is due, or the application has work to do. asyncio's own sockets,
  subprocesses and `call_soon_threadsafe` keep working; they are registered
  with the same Tokio driver. The GIL is released only while Tokio parks.
* **The ASGI interface is C, not Python.** `send` and `receive` are native
  vectorcall objects. The scope is a copy of a prebuilt dict with interned
  keys. Header names are cached. `await send(...)` writes to the socket
  before it returns, and hands back an already-completed awaitable unless the
  client is slow to read (then a real future provides backpressure). A body
  that has already arrived is returned by `await receive()` without
  suspending.
* **HTTP/1.1 in Rust:** `httparse` for heads, keep-alive and pipelining,
  content-length and chunked bodies both ways, `Expect: 100-continue`,
  HEAD/204/304 semantics, request smuggling checks (TE+CL, invalid lengths),
  header timeouts, a head size limit, and graceful shutdown that finishes
  in-flight requests.
* **WSGI too.** A two-argument application (Flask, Django's WSGI handler,
  anything PEP 3333) is detected and served the same way; `--protocol wsgi`
  or `asgi` overrides the guess. The application is called inline once its
  body has been read; `start_response` is a native object that doubles as
  `write()`, and the response iterable is sent block by block, parking the
  connection on the socket between blocks so a slow client holds up only its
  own generator. `--wsgi-threads N` runs the application on N threads per
  worker instead, for blocking handlers; the worker thread still does all
  the socket work.
* **Operations, in the server:** an access log (`--access-log`, text or
  `--access-log-format json`) buffered per worker and written in batches;
  `--health-check-path` answered without Python; `--drain-delay` for load
  balancers; `--max-connections`; `--forwarded-allow-ips` for
  `X-Forwarded-*` and `Forwarded`; `--request-id`, `--trace-context` and
  `--request-start-header` for tracing and queue-time APMs;
  `--rate-limit N/s` counted across every worker; `--unix` / `--uds`;
  `--reload` and `SIGHUP` replace process workers one at a time;
  `--venv` / `--no-auto-venv`; `--no-lifespan`;
  `--static-dir PREFIX=DIR`; `--compress` / `--compress-static`;
  `--cache-size` shared by every worker;
  `--tls-cert` / `--tls-key` (SNI when repeated), `--hsts`, `--redirect-http`;
  HTTP/2 by default (`--no-http2`, `--http2-only`);
  HTTP/3 over QUIC (`--http3`, `--quic-port`) and WebTransport
  (ASGI `webtransport.*`: streams and datagrams);
  Prometheus on `--metrics-port` / `--metrics-host`.
* **Workers:** one process by default; `--workers N` starts N processes that
  share the listening socket, or N threads with `--worker-mode thread`, which
  on free-threaded Python run in parallel in one process. Each worker is a
  complete, independent loop.

## Performance

### FastAPI throughput

With one Weft worker, `accelerate(app)` delivered **1.92× the average
throughput** of standard FastAPI across these three small endpoints.
Both FastAPI configurations used the default router.

| Route | Raw ASGI (req/s) | FastAPI (req/s) | FastAPI with `accelerate` (req/s) |
|---|---:|---:|---:|
| `GET /` | 129,608 | 21,082 | 39,244 |
| `GET /user/123` | 126,665 | 16,290 | 34,152 |
| `POST /user` | 124,909 | 20,167 | 36,907 |
| **Mean** | **127,061** | **19,180** | **36,768** |

Run `python -m bench.fastapi_accelerate` from a source checkout with the
test dependencies installed. This local run used CPython 3.15.3, FastAPI
0.168.1 and 256 persistent HTTP/1.1 connections in a closed loop. Each
route reports the median of three two-second samples after a one-second
warmup. The mean weights all three routes equally.

These handlers do very little application work. The POST has an empty
body. Use `--body` to measure JSON validation or `--workload` to include
dependencies and response models. Expect smaller gains when database
queries or external services dominate request time.

### Server comparisons

the-benchmarker contract, 256 connections, 4 workers, `zrk` open-loop ramp,
CPython 3.14.7. Median of three 15 s runs, every request 2xx.
[How that was measured.](https://github.com/grepjava/weft/blob/master/BENCHMARKS.md)

| app | Weft | Peregrine 1.1.7 | Granian 2.8.3 |
|---|---:|---:|---:|
| raw ASGI | 140,570 | **141,791** | 74,026 |
| raw WSGI | 151,752 | **200,227** | 87,733 |
| FastAPI 0.141 | 34,551 | **36,433** | 23,061 |

Weft is 1.5–1.9× Granian on this machine. Raw ASGI and FastAPI match
Peregrine; WSGI does not — Peregrine's WSGI path has no asyncio.

Closed loop on Windows 11, one worker, 64 connections
(`python bench/matrix.py --set fastapi`), requests per second:

| scenario | uvicorn + httptools | weft | weft, 3.14t |
|---|---:|---:|---:|
| `GET /` (JSON) | 5,150 | 9,190 | 9,450 |
| path parameter + response model | 4,300 | 7,350 | 7,170 |
| 50-item response model list | 2,760 | 3,630 | 3,130 |
| `POST` JSON body | 4,080 | 6,360 | 6,570 |
| 64 KB response | 4,490 | 7,550 | 7,890 |
| `asyncio.sleep(0.01)`, 256 connections | 3,630 | 6,080 | 6,420 |

Each server uses one core. With four worker processes (`--set scaling`),
`GET /` reaches 35,200 requests per second against uvicorn's 24,300, and
the path parameter endpoint 26,800 against 20,100.

### Optional FastAPI acceleration

The adapter ships with Weft 0.3.0 and requires
stable FastAPI 0.141.x through 0.168.x for acceleration. Weft itself has
no FastAPI dependency.

Save this example as `app.py` and run `weft app:app`. Call
`accelerate(app)` after registering all routes and before serving. It returns
the same app and leaves the endpoint definitions and OpenAPI schema in place.

```python
from fastapi import FastAPI
from weft.contrib.fastapi import accelerate

app = FastAPI()

@app.get("/user/{id}")
async def get_user(id: int):
    return {"id": id}

accelerate(app)
```

Visit [http://127.0.0.1:8000/user/123](http://127.0.0.1:8000/user/123)
to get `{"id":123}`. Keep route definitions fixed after setup. For larger
route tables, you can also [index routes](#fastapi-and-starlette-route-indexing)
after calling `accelerate(app)`.

Weft prepares a plan for eligible async endpoints and their nested async
dependencies. It runs dependencies in order and respects `Depends(use_cache=...)`
within each request. Path, query, header and cookie values still go through
FastAPI's validators. FastAPI handles response model validation, filtering and
serialization, including Pydantic's direct JSON output. Middleware and exception
handlers still run. Direct `Response` objects pass through and Weft never caches
endpoint results.

For endpoints without dependencies or request bodies, the adapter keeps both
FastAPI cleanup stacks and skips unwinding empty stacks. Registered callbacks
still run in their usual order. For already encoded JSON, Weft builds fresh
response headers from the byte length and media type.

For simple scalar query parameters, the adapter uses a Rust parser for plain
ASCII input. Repeated keys use the last value, including a blank value.
Queries with percent escapes, plus signs, non-ASCII bytes or list parameters
use Starlette's parser. The ASGI server always passes through the original
query bytes.

The adapter handles a single JSON body parameter declared on the endpoint.
Starlette reads and decodes the body, then FastAPI validates it after the
dependencies and other parameters run. This applies to nonempty requests
with `Content-Type: application/json` or `application/json; charset=utf-8`.
Other content types, empty bodies and requests subject to FastAPI body
limits use the standard handler.

For JSON routes without a response model, Weft can encode plain Python
values directly to UTF-8 bytes in Rust. This covers strings, signed 64-bit
integers, finite floats, booleans, `None`, lists and string-keyed dictionaries.
The native encoder handles up to eight levels of containers and 1 MiB of
output. Larger or unsupported values use the existing Python path. FastAPI
still handles custom conversions and keys beginning with `_sa` that may
contain private SQLAlchemy state.

Use `acceleration_report(app)` before or after `accelerate(app)` to inspect
FastAPI HTTP routes without replacing any handlers.

```python
from weft.contrib.fastapi import acceleration_report

report = acceleration_report(app)
for route in report["routes"]:
    print(route["methods"], route["path"], route["status"], route["reason"])
```

The report marks routes as `eligible`, `accelerated` or `skipped` and gives a
reason for each skipped route. It describes the handlers installed at setup.
Individual requests can still use FastAPI's standard handler. On unsupported
versions, the report includes `fastapi_version`, sets `supported` to `False`
and returns an empty route list.

Keep route definitions fixed after setup. The adapter supports default JSON,
`JSONResponse` and `PlainTextResponse` routes. Forms, files, embedded or
multiple body fields, body parameters declared in dependencies, injected
`Request`, `Response` or background tasks, a sync or generator dependency,
security scopes, explicit dependency scopes or concurrency limits keep the
whole route on FastAPI's standard handler. Custom wrappers, active telemetry
and dependency overrides also use the standard handler for affected routes.

For `include_router()`, Weft specializes each inclusion separately when
FastAPI stores a handler for it. The same router can have different prefixes,
authentication requirements and response classes in different places. Weft
leaves the shared router unchanged. FastAPI versions that build these
handlers per request keep their standard behavior.

The adapter uses FastAPI internals. On unsupported versions,
`accelerate(app)` leaves the application unchanged.

Run `python -m bench.fastapi_accelerate` with the test dependencies installed
to compare raw ASGI and FastAPI with and without acceleration on three small
HTTP routes. Add `--workload` to compare FastAPI with and without acceleration
on query validation, nested dependencies and single- and 50-user model
responses. Use `--body` for JSON POSTs with model validation, including
an order route with path parameters and nested dependencies. The benchmark
checks the expected status code and response bytes on each request.
Use `--query` to compare the native parser with Starlette's
parser while keeping the rest of the adapter enabled on both apps.
Use `--json` to compare accelerated handlers with and without native encoding
on a small dictionary, a 50-user list and a response requiring key filtering.
Use `--dispatch` to measure the effect of adding `index_routes` to an
accelerated app on the three small HTTP routes and a JSON endpoint.
Combine it with `--body` or `--workload` to measure indexing on those workloads.

Run `python -m bench.fastapi_mixed` to measure throughput, server CPU time per
request and p99 latency across four routes on an included router with CORS
middleware. One in four requests reads from a local in-memory SQLite database.
Add `--json` to isolate the encoder change with acceleration enabled on both runs.
The benchmark checks status codes, response bodies and CORS headers. It
requires a FastAPI version that stores handlers for included routes, such
as 0.168.1.

To measure PostgreSQL over TCP, install `asyncpg`, set `WEFT_BENCH_PG_DSN`
to a test database and run `python -m bench.fastapi_mixed --postgres --pool-size 8`.
Each pooled connection creates a temporary indexed table with 1,000 rows.
Use a direct connection with permission to create temporary tables.
The benchmark reports mean HTTP lookup latency alongside time spent
acquiring a connection, fetching a row and returning the connection to the
pool. Timings include event loop scheduling. Each metric is the median of
three two-second samples after a one-second warmup.

### FastAPI and Starlette route indexing

Call `index_routes` once after registering routes and before starting the
server. Starlette and FastAPI can use it independently. For accelerated
FastAPI apps, call `accelerate` first so the index can reuse a successful
match, including on routes with async dependencies and JSON bodies. These
routes still use FastAPI's request and dependency cleanup stacks.

```python
from weft.contrib.fastapi import accelerate, index_routes

accelerate(app)  # Optional, FastAPI only
index_routes(app)
```

Literal paths use a dictionary lookup. For parameterized routes, the index
chooses a fixed segment that rules out as many other routes as possible.
For example, `/orgs/{org}/orders/{id}` can use `orders` to distinguish it
from `/orgs/{org}/users/{id}`. Candidates are checked in registration order.
The index uses the route's converters and preserves parent path parameters.
FastAPI still runs dependencies and validates responses. A wildcard registered
before a literal path retains precedence.

Use a standard router without router-level middleware and keep routes, order
and methods fixed after indexing. If an app-wide body limit wraps the router,
use `accelerate` alone. A mount, included router object or custom
matcher ends the indexed prefix. Misses, ambiguous methods and non-HTTP
requests use the standard dispatcher. Small tables, early matches and routes
with few distinguishing segments can see a small slowdown.

Run `python -m bench.route_index 12000` with the test dependencies installed
to compare the last literal route with and without indexing. The benchmark
uses one local HTTP/1.1 connection with 16 requests per batch and reports
the median of five samples after warmup.

Run `python -m bench.route_index 1000 --dynamic --accelerate` to compare the
first and last parameterized routes with and without indexing. This uses
one worker, 256 persistent connections and the median of three two-second
samples after warmup. Omit `--accelerate` to test standard FastAPI handlers.

## Install

```
pip install weft-server
```

Distribution name: `weft-server` (the PyPI name `weft` belongs to an unrelated
project). Import package `weft`, CLI `weft`. CPython 3.10+; wheels for Linux,
macOS and Windows. Tested on 3.14 and free-threaded 3.14t.

To build from a source checkout with Rust and uv installed, run these
commands in the repository root.

```
uv venv --python 3.14 .venv
uv pip install maturin
uv run --no-sync maturin develop --release
```

For the FastAPI example, install FastAPI in the same environment with
`uv pip install "fastapi>=0.141,<0.169"` and run `.venv/bin/weft app:app`
on Linux or macOS, or `.venv\Scripts\weft.exe app:app` on Windows.

## Scope

Supported: ASGI 3.0 HTTP (spec 2.4), WebSocket and lifespan (recommended);
WSGI (PEP 3333); HTTP/1.0, 1.1, HTTP/2 (h2c prior knowledge, ALPN over TLS)
and HTTP/3 over QUIC; WebTransport (ASGI `webtransport.*`); TCP and unix
sockets; TLS (rustls). ACME is left to the reverse proxy (Caddy).

`weft.contrib.ResumableUploads` is the IETF resumable upload protocol
(interop 9): a 104 before the body is read, HEAD for the offset, PATCH to
append, DELETE to cancel. A client that does not send `Upload-Complete`
gets an ordinary upload. `weft.contrib` also has the framework helpers a
WebTransport or HTTP/3 app usually writes once: `WebTransportRouter`
(Starlette `{name}` / Django `<int:pk>` paths), `WebTransportEndpoint`,
`AltSvcMiddleware`, and `weft.webtransport.WebTransportSession`.
Starlette, FastAPI and Django serve HTTP/3 unchanged; the routers exist
because those frameworks assert on `scope["type"]` before they would see
a `webtransport` session.

## Tests

```
pytest tests
```

The suite runs raw ASGI and WSGI apps and a FastAPI app over real sockets, in
process, thread and inline worker modes, on both the standard and the
free-threaded interpreter.
