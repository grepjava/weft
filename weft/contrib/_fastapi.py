"""FastAPI handler specialization. Imported only by accelerate()."""

import inspect

from fastapi import routing
from fastapi.datastructures import DefaultPlaceholder
from fastapi.dependencies.utils import request_params_to_args
from fastapi.exceptions import RequestValidationError
from fastapi.utils import is_body_allowed_for_status_code
from starlette.responses import JSONResponse, PlainTextResponse, Response


# FastAPI captures these when registering the route. A later metadata edit
# must never silently change which fields the handler exposes.
_HANDLER_SETTINGS = (
    'dependant',
    'body_field',
    'status_code',
    'response_class',
    'response_field',
    'response_model_include',
    'response_model_exclude',
    'response_model_by_alias',
    'response_model_exclude_unset',
    'response_model_exclude_defaults',
    'response_model_exclude_none',
)


def _eligible(dep):
    return (
        inspect.isfunction(dep.call)
        and inspect.iscoroutinefunction(dep.call)
        and not hasattr(dep.call, '__wrapped__')
        and not dep.body_params
        and not dep.request_param_name
        and not dep.websocket_param_name
        and not dep.http_connection_param_name
        and not dep.response_param_name
        and not dep.background_tasks_param_name
        and not dep.security_scopes_param_name
        and not dep.own_oauth_scopes
        and not dep.parent_oauth_scopes
        and getattr(dep, 'concurrency', None) is None
        and all(child.scope is None and _eligible(child) for child in dep.dependencies)
    )


def _from_factory(func, factory):
    # Check the actual code, since functools.wraps copies names and modules.
    return inspect.isfunction(func) and inspect.isfunction(factory) and func.__code__ in factory.__code__.co_consts


def specialize(app):
    for route in app.router.routes:
        if (
            type(route) is not routing.APIRoute
            or route.body_field is not None
            or route.is_json_stream
            or route.is_sse_stream
        ):
            continue
        if route.dependant.call is not route.endpoint or not _eligible(route.dependant):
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
        settings = inspect.getclosurevars(original).nonlocals
        if any(key not in settings or settings[key] is not getattr(route, key) for key in _HANDLER_SETTINGS):
            continue
        if route.dependant.dependencies and settings.get('dependency_overrides_provider') is not app:
            continue
        route.app = routing.request_response(_handler(route, original, response_class, app))


def _scalar_parameters(fields, name):
    """Bind validators for plain scalar names. Leave defaults and aliases to FastAPI."""
    bindings = []
    for field in fields:
        info = field.field_info
        if (
            info.annotation not in (int, str, float, bool)
            or field.alias != field.name
            or info.validation_alias is not None
        ):
            return None
        bindings.append((field.name, field.validate, (info.in_.value, field.name)))

    def validate(request):
        source = getattr(request, name)
        # Decide before calling any validator, including user-provided ones.
        for key, _, _ in bindings:
            if key not in source or source[key] is None:
                return request_params_to_args(fields, source)
        values, errors = {}, []
        for key, check, loc in bindings:
            value, invalid = check(source[key], values, loc=loc)
            if invalid:
                errors.extend(invalid)
            else:
                values[key] = value
        return values, errors

    return validate


def _parameters(dep):
    groups = [
        (fields, name)
        for fields, name in (
            (dep.path_params, 'path_params'),
            (dep.query_params, 'query_params'),
            (dep.header_params, 'headers'),
            (dep.cookie_params, 'cookies'),
        )
        if fields
    ]
    if not groups:
        return None
    if len(groups) == 1:
        fields, name = groups[0]
        if name in ('path_params', 'query_params'):
            validate = _scalar_parameters(fields, name)
            if validate:
                return validate

        def single(request):
            return request_params_to_args(fields, getattr(request, name))

        return single

    def multiple(request):
        values, errors = {}, []
        for fields, name in groups:
            args, invalid = request_params_to_args(fields, getattr(request, name))
            values.update(args)
            errors.extend(invalid)
        return values, errors

    return multiple


def _plan(dep, checks):
    """Bind the dependency tree once. Only values and errors belong to a request."""
    params = _parameters(dep)
    checks.append((dep, dep.call, tuple(dep.dependencies)))
    children = [(child.name, child.call, child.use_cache, _plan(child, checks)) for child in dep.dependencies]

    async def solve(request, cache, errors):
        values = {}
        for name, call, use_cache, solve_child in children:
            # FastAPI resolves and validates children even on a cache hit.
            # A failed branch must not suppress validation of later siblings.
            before = len(errors)
            args = await solve_child(request, cache, errors)
            if len(errors) != before:
                continue
            # Eligibility excludes scopes and callable objects, so a function
            # alone identifies its cache entry. Uncached calls can seed it.
            if use_cache and call in cache:
                result = cache[call]
            else:
                result = await call(**args)
                cache.setdefault(call, result)
            if name is not None:
                values[name] = result
        if params:
            args, invalid = params(request)
            errors.extend(invalid)
            values.update(args)
        return values

    return solve


def _unchanged(checks):
    for dep, call, children in checks:
        if dep.call is not call or len(dep.dependencies) != len(children):
            return False
        for index, child in enumerate(children):
            if dep.dependencies[index] is not child:
                return False
    return True


def _context(request, dep):
    context = routing._extract_endpoint_context(dep.call).copy()
    root = request.scope.get('root_path', '').rstrip('/')
    context['path'] = f'{request.method} {root}{dep.path}'
    return context


def _handler(route, original, response_class, app):
    dep = route.dependant
    endpoint = dep.call
    checks = []
    solve = _plan(dep, checks) if dep.dependencies else None
    params = None if solve else _parameters(dep)
    status = route.status_code or 200
    field = route.response_field
    dump_json = field is not None and isinstance(route.response_class, DefaultPlaceholder)
    telemetry = getattr(routing, 'get_telemetry_data', None)

    async def handle(request):
        if telemetry and telemetry() is not None:
            return await original(request)

        if solve:
            if app.dependency_overrides or not _unchanged(checks):
                return await original(request)
            errors = []
            values = await solve(request, {}, errors)
        elif dep.dependencies or dep.call is not endpoint:
            return await original(request)
        elif params:
            values, errors = params(request)
        else:
            values = errors = None

        if errors:
            # Re-entering the original handler would repeat validators and dependencies.
            raise RequestValidationError(errors, endpoint_ctx=_context(request, dep))
        result = await endpoint(**values) if values else await endpoint()
        if isinstance(result, Response):
            return result

        if field is None:
            content = await routing.serialize_response(field=None, response_content=result)
        else:
            # Keep FastAPI's response validation, filtering and Pydantic JSON bytes.
            content = await routing.serialize_response(
                field=field,
                response_content=result,
                include=route.response_model_include,
                exclude=route.response_model_exclude,
                by_alias=route.response_model_by_alias,
                exclude_unset=route.response_model_exclude_unset,
                exclude_defaults=route.response_model_exclude_defaults,
                exclude_none=route.response_model_exclude_none,
                endpoint_ctx=_context(request, dep),
                dump_json=dump_json,
            )
        if dump_json:
            response = Response(content, status_code=status, media_type='application/json')
        else:
            response = response_class(content, status_code=status)
        if not is_body_allowed_for_status_code(status):
            response.body = b''
        return response

    return handle
