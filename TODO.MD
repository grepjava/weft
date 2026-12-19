# FastAPI acceleration

Keep Weft's HTTP engine and ASGI runtime independent of FastAPI. Applications
opt in after route registration with `weft.contrib.fastapi.accelerate(app)`.
Keep the standard FastAPI handler whenever the adapter cannot preserve behavior.

## Phase 1 — Simple async routes

- [x] Skip dependency solving for eligible functions with no arguments or only
  path parameters. Reuse FastAPI's validators and data serializer.
- [x] Preserve middleware, exception handling, OpenAPI, background tasks and
  direct responses. Avoid caching results or repeating endpoint calls.
- [x] Keep wrapped routes on the standard path. Check authentication,
  overrides, telemetry and body limits.
- [x] Compare raw ASGI, FastAPI and accelerated FastAPI on the three benchmarker
  routes with `python -m bench.fastapi_accelerate`.
- [x] Add a compatibility workflow covering both ends of the FastAPI range
  with two Starlette and Pydantic combinations.
- [ ] Review handler changes before widening the version range.
- [x] Specialize stored handlers for included routers. Test the same router
  under different prefixes, authentication rules, body limits and response
  classes, including nested routers.
- [x] Measure throughput, CPU per request, p99 latency and errors with CORS,
  async dependencies and SQLite reads using `python -m bench.fastapi_mixed`.
- [x] Measure PostgreSQL over loopback TCP with 2, 8 and 16 connections.
  Compare pool acquisition, fetch and release times with HTTP lookup latency
  using `python -m bench.fastapi_mixed --postgres --pool-size 8`.
- [ ] Repeat the PostgreSQL workload across hosts to measure network latency.

## Phase 2 — Validation and serialization

- [x] Profile query parsing and response-model validation separately. Reuse
  FastAPI's Pydantic JSON serialization and bind simple scalar validators.
- [x] Test model filtering, aliases, exclusions, custom serializers and error
  responses against standard FastAPI.
- [x] Precompute nested async dependency calls. Test execution order,
  per-request caching, overrides, validation failures and authorization.
- [x] Compare query, dependency and model routes over HTTP with
  `python -m bench.fastapi_accelerate --workload`.
- [x] Reduce peak traced memory in dependency plans by reusing leaf argument
  dictionaries and skipping the cache when no dependencies repeat.
- [x] Report eligible, accelerated and skipped HTTP routes with
  `weft.contrib.fastapi.acceleration_report(app)`. Include the reason for
  each skipped route.
- [x] Bind validators for optional scalar parameters and mixed parameter
  groups. Keep FastAPI's handling of missing values, aliases and defaults.
- [x] Speed up plain JSON responses without a response model. Test private
  SQLAlchemy keys, non-string keys, nested data and custom serializers.
- [x] Accelerate single JSON request bodies. Compare validation errors,
  authorization order, content types, overrides and body limits with FastAPI.
  Measure model POSTs and nested dependencies with
  `python -m bench.fastapi_accelerate --body`.
- [x] Index parameterized routes in FastAPI and Starlette. Test route order,
  converters, method mismatches, redirects and mounts. Compare early and late
  hits with `python -m bench.route_index 1000 --dynamic --accelerate`.
- [x] Reuse the indexed match on simple accelerated routes, skip empty
  cleanup work and build headers directly for encoded JSON. Check cleanup
  order, dependency overrides, telemetry and background errors. Compare
  indexed dispatch with `python -m bench.fastapi_accelerate --dispatch`.

## Phase 3 — Native acceleration

- [x] Profile query parsing and add a native parser for plain ASCII scalar
  queries. Keep the decision to use it in the FastAPI adapter.
- [x] Compare parsers with `python -m bench.fastapi_accelerate --query`.
  Verify matching responses, including repeated keys and encoded values,
  and check raw ASGI and Starlette throughput with FastAPI absent.
- [x] Encode plain JSON responses in Rust without a Python tree copy.
  Verify Starlette response bytes, SQLAlchemy key filtering and fallbacks.
  Compare HTTP throughput with `python -m bench.fastapi_accelerate --json`
  and mixed workload CPU and p99 with `python -m bench.fastapi_mixed --json`.
