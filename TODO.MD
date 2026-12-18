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
- [ ] Evaluate included routers using each inclusion's effective dependencies,
  prefixes and response settings. Test one router mounted with different
  authentication requirements.
- [ ] Measure mixed traffic with middleware, database calls and dependencies.
  Track throughput, CPU per request, p99 latency and errors.

## Phase 2 — Validation and serialization

- [x] Profile query parsing and response-model validation separately. Reuse
  FastAPI's Pydantic JSON serialization and bind simple scalar validators.
- [x] Test model filtering, aliases, exclusions, custom serializers and error
  responses against standard FastAPI.
- [x] Precompute nested async dependency calls. Test execution order,
  per-request caching, overrides, validation failures and authorization.
- [x] Compare query, dependency and model routes over HTTP with
  `python -m bench.fastapi_accelerate --workload`.
- [ ] Measure and reduce per-request Python allocations in dependency plans.
- [ ] Report which routes use acceleration and why others keep their handlers.

## Phase 3 — Native acceleration

- [ ] Profile the remaining Python work and prototype native code only for
  measured bottlenecks. Keep framework-specific decisions in the adapter.
- [ ] Compare the prototype with the Python adapter on identical workloads.
  Require matching responses and verify raw ASGI and other frameworks retain
  their performance without installing FastAPI.
