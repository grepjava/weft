"""Benchmark-only compiler for simple FastAPI GET routes. Requires the sibling Rust extension."""

from functools import partial

from fastapi import FastAPI, routing
from fastapi.exceptions import RequestValidationError
from starlette.convertors import StringConvertor
from starlette.responses import JSONResponse, Response
from starlette.routing import Route, compile_path

from weft.contrib import _fastapi as adapter
from weft.contrib.fastapi import _check_app

from . import _get_plan


def _compile(route, router, key):
    if type(route) is not routing.APIRoute or 'handle' in vars(route):
        return None
    candidate = adapter._candidate(route, router.dependency_overrides_provider)
    if not isinstance(candidate, tuple):
        return None
    original, response_class = candidate
    dep = route.dependant
    if (
        dep.dependencies
        or route.body_field
        or dep.query_params
        or dep.header_params
        or dep.cookie_params
        or route.response_field
        or response_class is not JSONResponse
        or route.status_code not in (None, 200)
        or len(dep.path_params) != int(key is not None)
    ):
        return None
    binding = None
    if key is not None:
        field = dep.path_params[0]
        if field.name != key or field.alias != key or field.field_info.validation_alias is not None:
            return None
        binding = (key, partial(field.validate, loc=('path', key)))

    endpoint = route.endpoint
    telemetry = getattr(routing, 'get_telemetry_data', None)

    async def run(request):
        if dep.call is not endpoint or dep.dependencies or (telemetry and telemetry() is not None):
            return await original(request)
        pending = _get_plan.invoke(endpoint, binding, request.scope)
        if isinstance(pending, list):
            raise RequestValidationError(pending, endpoint_ctx=adapter._context(request, dep))
        result = await pending
        if isinstance(result, Response):
            return result
        encoded = adapter._simple_json(result, b'_sa')
        if encoded is not None:
            return adapter._JSONBytesResponse(encoded, 200)
        # The endpoint already ran. Only delegate serialization.
        return JSONResponse(await routing.serialize_response(field=None, response_content=result))

    metadata = {'router': router, 'route': route, 'endpoint': endpoint}
    return metadata, key, adapter._request_response(run)


def install(app: FastAPI):
    """Compile once before serving. Keep the unmodified dispatcher for misses."""
    router = app.router
    handle = Route.handle
    api_handle = routing.APIRoute.handle
    if (
        not _check_app(app, 'native_get')[1]
        or type(router) is not routing.APIRouter
        or router.middleware_stack != router.app
        or adapter.indexed_dispatch(router) is None
        or getattr(handle, '__module__', None) != 'starlette.routing'
        or getattr(api_handle, '__module__', None) != 'fastapi.routing'
        or hasattr(handle, '__wrapped__')
        or hasattr(api_handle, '__wrapped__')
    ):
        return ()
    routes = router.routes
    size = len(routes)
    literals, prefixes = {}, {}
    entries = [None]
    installed = []
    for route in routes:
        if type(route) not in (Route, routing.APIRoute) or 'matches' in vars(route) or not route.methods:
            break
        pattern, _, _ = compile_path(route.path)
        if pattern != route.path_regex:
            break
        path = route.path
        key = None
        prefix, _, last = path.rpartition('/')
        if route.param_convertors:
            if len(route.param_convertors) != 1:
                break
            key, converter = next(iter(route.param_convertors.items()))
            if type(converter) is not StringConvertor or last != '{' + key + '}':
                break
            table, name = prefixes, prefix
        else:
            if last and prefix in prefixes:
                continue  # an earlier parameter already claims this literal
            table, name = literals, path
        if 'GET' not in route.methods or name in table:
            continue
        plan = _compile(route, router, key)
        if plan is None:
            table[name] = 0  # block later routes shadowed by a standard handler
        else:
            table[name] = len(entries)
            entries.append(plan)
            installed.append(path)

    if not installed:
        return ()
    dispatch = _get_plan.GetIndex(literals, prefixes).dispatch
    plans = tuple(entries)
    fallback = router.middleware_stack
    matches = Route.matches
    api_matches = routing.APIRoute.matches

    async def get(scope, receive, send):
        if (
            type(scope) is dict
            and scope['type'] == 'http'
            and scope['method'] == 'GET'
            and not scope.get('root_path')
            and 'path_params' not in scope
            and 'router' not in scope
            and 'fastapi' not in scope
            and 'fastapi.telemetry' not in scope
            and router.routes is routes
            and len(routes) == size
            and Route.matches is matches
            and routing.APIRoute.matches is api_matches
            and Route.handle is handle
            and routing.APIRoute.handle is api_handle
        ):
            path = scope['path']
            if type(path) is str and path.isascii() and not path.endswith('\n'):
                task = dispatch(path, plans, scope, receive, send)
                if task is not None:
                    await task
                    return
        await fallback(scope, receive, send)

    router.middleware_stack = get
    return tuple(installed)
