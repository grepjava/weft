"""FastAPI handler specialization. Imported only by accelerate()."""

import inspect

from fastapi import routing
from fastapi.datastructures import DefaultPlaceholder
from fastapi.dependencies.utils import request_params_to_args
from fastapi.exceptions import RequestValidationError
from fastapi.utils import is_body_allowed_for_status_code
from starlette.responses import JSONResponse, PlainTextResponse, Response


def _eligible(route):
    dep = route.dependant
    return (
        dep.call is route.endpoint
        and inspect.isfunction(dep.call)
        and inspect.iscoroutinefunction(dep.call)
        and not hasattr(dep.call, '__wrapped__')
        and not dep.dependencies
        and not dep.query_params
        and not dep.header_params
        and not dep.cookie_params
        and not dep.body_params
        and not dep.request_param_name
        and not dep.websocket_param_name
        and not dep.http_connection_param_name
        and not dep.response_param_name
        and not dep.background_tasks_param_name
        and not dep.security_scopes_param_name
        and route.body_field is None
        and route.response_field is None
        and not route.is_json_stream
        and not route.is_sse_stream
    )


def _from_factory(func, factory):
    # Check the actual code, since functools.wraps copies names and modules.
    return inspect.isfunction(func) and inspect.isfunction(factory) and func.__code__ in factory.__code__.co_consts


def specialize(app):
    for route in app.router.routes:
        if type(route) is not routing.APIRoute or not _eligible(route):
            continue
        response_class = route.response_class
        if isinstance(response_class, DefaultPlaceholder):
            response_class = response_class.value
        if response_class is not JSONResponse and response_class is not PlainTextResponse:
            continue

        # Only replace FastAPI's own request_response(get_request_handler(...)).
        # Leave body limits, instrumentation, custom wrappers and previously
        # accelerated routes intact. Included routers have their own contexts.
        if not _from_factory(route.app, routing.request_response):
            continue
        original = inspect.getclosurevars(route.app).nonlocals.get('f')
        if not _from_factory(original, routing.get_request_handler):
            continue
        if inspect.getclosurevars(original).nonlocals.get('dependant') is not route.dependant:
            continue
        route.app = routing.request_response(_handler(route, original, response_class))


def _handler(route, original, response_class):
    dep = route.dependant
    fields = dep.path_params
    endpoint = dep.call
    status = route.status_code or 200
    telemetry = getattr(routing, 'get_telemetry_data', None)

    async def handle(request):
        if dep.dependencies or dep.call is not endpoint or (telemetry and telemetry() is not None):
            return await original(request)

        if fields:
            values, errors = request_params_to_args(fields, request.path_params)
            if errors:
                # Running the original handler here would run validators twice.
                context = routing._extract_endpoint_context(endpoint).copy()
                root = request.scope.get('root_path', '').rstrip('/')
                context['path'] = f'{request.method} {root}{dep.path}'
                raise RequestValidationError(errors, endpoint_ctx=context)
            result = await endpoint(**values)
        else:
            result = await endpoint()

        if isinstance(result, Response):
            return result
        # An unannotated endpoint may return data or a Response on any call.
        content = await routing.serialize_response(field=None, response_content=result)
        response = response_class(content, status_code=status)
        if not is_body_allowed_for_status_code(status):
            response.body = b''
        return response

    return handle
