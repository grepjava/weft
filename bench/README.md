# Weft benchmarks

Reproducible commands; raw results land in `bench/results/raw/<label>/`
(one JSON per scenario and repeat plus `meta.json` with the full environment),
and `bench/report.py` renders Markdown summaries.

## Prerequisites (this repository, Windows layout)

| Component | Location |
|---|---|
| Weft, standard Python 3.14.7 | `.venv` (`maturin develop --release`) |
| Weft, free-threaded Python 3.14.7t | `.venv-ft` (`maturin develop --release`) |
| uvicorn with httptools, the comparison baseline | `.venv` (`uv pip install --group bench`) |
| Load generator | `oha` 1.16.0 (`cargo install oha`) |
| Optional PostgreSQL | `WEFT_BENCH_PG_DSN=postgresql://user:password@127.0.0.1/db` |

Apps: `bench/apps/fastapi_app.py` (FastAPI 0.141.1 / Starlette 1.6.0 /
pydantic 2.13.5) and `bench/apps/fastapi_mw.py` (the same app behind
BaseHTTPMiddleware + CORSMiddleware, `--app fastapi-mw`). The `fastapi` scenario set
covers the typical request shapes (path params, response models, list
responses of 5/20 KB, dependencies, sync endpoints, JSON bodies).

## Running

```
# one configuration, one scenario set
python bench/run.py --label weft-1w --server weft --workers 1 --scenarios core

# the-benchmarker routes (GET /, GET /user/:id, POST /user) at 256 connections
python bench/run.py --label weft-asgi-min-256 --server weft --app asgi-min --scenarios benchmarker --concurrency 256
# same, against Peregrine (needs `python -m peregrine` on WEFT_BENCH_PY_PEREGRINE)
python bench/run.py --label peregrine-asgi-min-256 --server peregrine --app asgi-min --scenarios benchmarker --concurrency 256

# the matrix (python bench/matrix.py --list shows every configuration)
python bench/matrix.py --set fastapi
python bench/matrix.py --set scaling
python bench/matrix.py --set python-modes
python bench/matrix.py --set baseline --scenarios fastapi
python bench/matrix.py --set baseline --app fastapi-mw --scenarios fastapi

# fixed arrival rate instead of closed loop
python bench/matrix.py --set baseline --scenarios hello --rate 5000

# summary
python bench/report.py --out bench/results/summary.md
```

`run.py` records: offered load (closed loop concurrency or fixed rate),
successful throughput (2xx per second), status distribution, oha error
distribution, p50/p95/p99 latency, server process-tree CPU seconds and
average cores, peak and end RSS, native thread count, and the exact server
command line. Warmup (3 s by default) and server startup are outside the
measured intervals.

Memory is recorded three ways, each summed over the process tree
(`server_mem_idle` / `server_mem_peak` / `server_mem_mean` /
`server_mem_end`, keys `rss`, `private`, `uss`):

* `rss`: working set; on Windows shared DLL and interpreter pages are counted
  once *per process*, so summed RSS over-states multi-process configurations;
* `private`: committed private bytes (no shared pages), the fair number for
  comparing worker processes with worker threads;
* `uss`: unique set size, resident pages private to the process.

`server_mem_idle` is sampled after startup and the 1 s settle, before any
request. `--retained-wait S` sleeps `S` seconds after each run and records
`server_mem_retained`: memory still held once the server is idle again.

## Caveats that apply to every number

* Load generator and server share one machine; `matrix.py` pins them to
  disjoint CPU sets (server CPUs 0-7, oha CPUs 12-19 by default).
* Closed-loop tests (`-c`) measure throughput at saturation; fixed-rate tests
  (`--rate`) measure latency under a given offered load with latency
  correction. A configuration that rejects more requests is not "faster";
  compare the 2xx count.
* Repeats are reported as mean ± standard deviation.
* Back-to-back runs with thousands of short-lived connections exhaust the
  client's ephemeral ports on Windows (error 10048); space such runs by
  2 minutes.

## ASGI and FastAPI CPU cost

Run these commands from the repository root with the test dependencies and
a release build installed.

```
python -m bench.fastapi_accelerate
python -m bench.asgi_headers
```

The first command compares raw ASGI, FastAPI and accelerated FastAPI on
`GET /`, `GET /user/123` and `POST /user`. The second varies the number of
HTTP/1.1 request headers (2 or 14) and application response headers (1 or 12).
Its two-byte response reports the number of headers received. Each request
uses the same header values, including two fields with the same name.

Both commands use one worker and four local client processes with 64
persistent connections each. They check status, content length and body.
After one second of warmup per route, the driver reports median throughput
over three two-second samples and mean server process CPU time per request.
The CPU calculation includes requests that finished just after a sample
ended. Throughput counts only responses completed by the deadline.

When comparing releases, use the same benchmark code for both builds.
Alternate the order of the builds and use the same `PYTHONHASHSEED` within
each pair of runs to reduce variation from Python dictionary lookups.

To compare accelerated handlers with and without route indexing, run
`python -m bench.fastapi_accelerate --dispatch`. Add `--body` for JSON
POSTs or `--workload` for query validation, dependencies and response models.

Keep telemetry settings the same across builds. In a separate local test
with FastAPI 0.168.1 and no configured OpenTelemetry providers, creating
the benchmark app with `FastAPI(telemetry={'tracing': False, 'metrics': False, 'logs': False})`
saved about 3 µs of CPU per request in memory on the three indexed routes.
This disables FastAPI's native tracing, metrics and logs. Weft leaves these
settings under application control.

## Idle application sockets

With the test dependencies and a release build installed, run the following
from the repository root.

```
python -m bench.idle_fds 0 1024 4096
```

The argument counts are idle readers registered with asyncio by one app.
Each reader uses a local socket pair, so allow two file descriptors per
reader in addition to the server and client sockets. The raw ASGI route and
the three FastAPI routes share a single HTTP/1.1 keep-alive connection with
one outstanding request. The script reports median requests per second over
five samples after warmup. This isolates selector overhead as the app's pool
of idle sockets grows. Use the concurrency benchmarks above to measure
throughput with many inbound HTTP connections.
