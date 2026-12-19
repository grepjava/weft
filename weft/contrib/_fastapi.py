"""FastAPI handler specialization. Imported only for supported FastAPI versions."""

import inspect
from contextlib import AsyncExitStack
from json import JSONDecodeError
from types import UnionType
from typing import Union, get_args, get_origin

from fastapi import routing
from fastapi.datastructures import DefaultPlaceholder
from fastapi.dependencies import utils
from fastapi.dependencies.utils import request_params_to_args
from fastapi.exceptions import RequestValidationError
from fastapi.params import Body
from fastapi.utils import is_body_allowed_for_status_code
from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse, Response
from starlette.routing import Route

from weft._weft import _simple_json, _simple_query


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


def _unsupported(dep, *, body_field=None):
    if not inspect.isfunction(dep.call) or not inspect.iscoroutinefunction(dep.call):
        return 'requires an async function'
    if hasattr(dep.call, '__wrapped__'):
        return 'wrapped function'
    if body_field is None:
        if dep.body_params:
            return 'request body in dependency'
    elif len(dep.body_params) != 1 or dep.body_params[0] is not body_field or type(body_field.field_info) is not Body:
        return 'requires a single non-embedded endpoint body'
    if (
        dep.request_param_name
        or dep.websocket_param_name
        or dep.http_connection_param_name
        or dep.response_param_name
        or dep.background_tasks_param_name
    ):
        return 'injected request, connection, response or background tasks'
    if dep.security_scopes_param_name or dep.own_oauth_scopes or dep.parent_oauth_scopes:
        return 'security scopes'
    if getattr(dep, 'concurrency', None) is not None:
        return 'concurrency limit'
    for child in dep.dependencies:
        if child.scope is not None:
            return 'explicit dependency scope'
        reason = _unsupported(child)
        if reason:
            name = child.name or (child.call.__name__ if inspect.isfunction(child.call) else '<unnamed>')
            return f'dependency {name} ({reason})'
    return None


def _from_factory(func, factory):
    # Check the actual code, since functools.wraps copies names and modules.
    return inspect.isfunction(func) and inspect.isfunction(factory) and func.__code__ in factory.__code__.co_consts


def _routes(routes, *, report=False, reason=None):
    # One APIRouter can be included many times with different dependencies,
    # prefixes and response classes. Never patch its shared source routes.
    included = getattr(routing, '_IncludedRouter', None)
    context = getattr(routing, '_EffectiveRouteContext', None)
    for route in routes:
        if type(route) is included:
            skip = reason
            if type(route.original_router) is not routing.APIRouter:
                skip = 'custom router'
            elif not hasattr(context, 'app'):
                skip = 'FastAPI builds the included handler per request'
            if report or not skip:
                yield from _routes(route.effective_candidates(), report=report, reason=skip)
            continue
        source = route.original_route if type(route) is context else route
        if type(source) is routing.APIRoute:
            yield route, reason
        elif report and isinstance(source, routing.APIRoute):
            yield route, 'custom route class'


def _original_handler(route):
    """Return the FastAPI handler, a skip reason, or None for either accelerated wrapper."""
    if _from_factory(route.app, _request_response):
        return None
    # Only replace FastAPI's own request_response(get_request_handler(...)).
    if not _from_factory(route.app, routing.request_response):
        return 'body limit' if getattr(route, 'max_body_size', None) is not None else 'wrapped route handler'
    original = inspect.getclosurevars(route.app).nonlocals.get('f')
    if _from_factory(original, _handler):
        return None
    if not _from_factory(original, routing.get_request_handler):
        return 'custom request handler'
    return original


def _candidate(route, app):
    """Return handler inputs, a reason for skipping, or None if already installed."""
    if route.is_json_stream or route.is_sse_stream:
        return 'streaming response'
    if route.dependant.call is not route.endpoint:
        return 'modified endpoint'
    reason = _unsupported(route.dependant, body_field=route.body_field)
    if reason:
        return reason
    response_class = route.response_class
    if isinstance(response_class, DefaultPlaceholder):
        response_class = response_class.value
    if response_class is not JSONResponse and response_class is not PlainTextResponse:
        return 'unsupported response class'

    original = _original_handler(route)
    if original is None or isinstance(original, str):
        return original
    settings = inspect.getclosurevars(original).nonlocals
    if any(key not in settings or settings[key] is not getattr(route, key) for key in _HANDLER_SETTINGS):
        return 'handler settings differ from route metadata'
    if route.body_field is not None and settings.get('embed_body_fields') is not False:
        return 'embedded request body'
    if route.dependant.dependencies and settings.get('dependency_overrides_provider') is not app:
        return 'custom dependency overrides provider'
    return original, response_class


def specialize(app):
    for route, _ in _routes(app.router.routes):
        candidate = _candidate(route, app)
        if isinstance(candidate, tuple):
            original, response_class = candidate
            handler = _handler(route, original, response_class, app)
            # Overrides can introduce yield dependencies at request time.
            # Keep FastAPI's full lifecycle for those routes and body readers.
            full = route.dependant.dependencies or route.body_field is not None
            wrap = routing.request_response if full else _request_response
            route.app = wrap(handler)


def indexed_dispatch(router):
    """Reuse the match for accelerated routes with either request lifecycle."""
    base_matches = Route.matches
    api_matches = routing.APIRoute.matches
    if (
        getattr(router, 'form_limits', None)
        or getattr(base_matches, '__module__', None) != 'starlette.routing'
        or getattr(api_matches, '__module__', None) != 'fastapi.routing'
        or hasattr(base_matches, '__wrapped__')
        or hasattr(api_matches, '__wrapped__')
    ):
        return None

    def prepare(route, scope, match):
        # Let FastAPI apply included-route context and report route selection
        # to telemetry. Respect instrumentation installed after indexing.
        if (
            'fastapi' in scope
            or 'fastapi.telemetry' in scope
            or Route.matches is not base_matches
            or routing.APIRoute.matches is not api_matches
        ):
            return False
        # Match Route.matches and APIRoute.matches without a second regex
        # search. Never mutate a mounted parent application's parameters.
        params = dict(scope['path_params']) if 'path_params' in scope else {}
        if match is not None:
            for key, raw in match.groupdict().items():
                params[key] = route.param_convertors[key].convert(raw)
        scope['endpoint'] = route.endpoint
        scope['path_params'] = params
        scope['route'] = route
        return True

    def bind(route):
        if type(route) is routing.APIRoute and _original_handler(route) is None:
            return prepare
        return None

    return bind


class _RouteStack(AsyncExitStack):
    """Avoid exception-context bookkeeping when no cleanup was registered."""

    async def __aexit__(self, typ, value, traceback):
        if self._exit_callbacks:
            return await super().__aexit__(typ, value, traceback)
        return False


def _request_response(handler):
    # Keep both FastAPI cleanup scopes, including for custom responses.
    # Starlette handles exceptions on the same request and tracks whether
    # sending the response has already started.
    async def dispatch(scope, receive, send):
        request = Request(scope, receive, send)

        async def respond(scope, receive, send):
            completed = False
            async with _RouteStack() as scope['fastapi_inner_astack']:
                async with _RouteStack() as scope['fastapi_function_astack']:
                    response = await handler(request)
                await response(scope, receive, send)
                completed = True
            if not completed:
                raise routing.FastAPIError('Response not awaited. A dependency suppressed an exception.')

        await routing.wrap_app_handling_exceptions(respond, request)(scope, receive, send)

    return dispatch


def describe_routes(app):
    rows = []
    for route, reason in _routes(app.router.routes, report=True):
        candidate = reason or _candidate(route, app)
        if isinstance(candidate, str):
            status, reason = 'skipped', candidate
        else:
            status = 'accelerated' if candidate is None else 'eligible'
        rows.append({'path': route.path, 'methods': sorted(route.methods), 'status': status, 'reason': reason})
    return rows


def _scalar_parameters(fields, name):
    """Bind scalar validators and leave missing values to FastAPI."""
    if not hasattr(utils, '_get_multidict_value') or not hasattr(utils, '_validate_value_with_model_field'):
        return None
    bindings = []
    for field in fields:
        info = field.field_info
        annotation = info.annotation
        if get_origin(annotation) in (Union, UnionType):
            args = [arg for arg in get_args(annotation) if arg is not type(None)]
            if len(args) == 1:
                annotation = args[0]
        if (
            annotation not in (int, str, float, bool)
            or field.alias != field.name
            or info.validation_alias is not None
            or info.default_factory is not None
            or (not info.is_required() and type(info.default) not in (int, str, float, bool, type(None)))
        ):
            return None
        bindings.append((field.name, field, field.validate, (info.in_.value, field.name)))

    parse = _simple_query if name == 'query_params' else None

    def validate(request):
        # Only scalar fields use the last occurrence of each key. Respect
        # cached request data, and leave encoded input to Starlette.
        if parse and type(request) is Request and not hasattr(request, '_query_params'):
            source = parse(request.scope['query_string'])
            if source is None:
                source = request.query_params
        else:
            source = getattr(request, name)
        values, errors = {}, []
        for key, field, check, loc in bindings:
            raw = source.get(key)
            if raw is None:
                # FastAPI versions differ on whether defaults are applied
                # during extraction or validation, and on validate_default.
                raw = utils._get_multidict_value(field, source, alias=key)
                value, invalid = utils._validate_value_with_model_field(field=field, value=raw, values=values, loc=loc)
            else:
                value, invalid = check(raw, values, loc=loc)
            if invalid:
                errors.extend(invalid)
            else:
                values[key] = value
        return values, errors

    return validate


def _parameter_group(fields, name):
    validate = _scalar_parameters(fields, name)
    if validate:
        return validate

    def general(request):
        return request_params_to_args(fields, getattr(request, name))

    return general


def _parameters(dep):
    groups = [
        _parameter_group(fields, name)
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
        return groups[0]

    def multiple(request):
        values, errors = {}, []
        for validate in groups:
            args, invalid = validate(request)
            values.update(args)
            errors.extend(invalid)
        return values, errors

    return multiple


def _plan(dep, checks):
    """Bind the dependency tree once. Only values and errors belong to a request."""
    params = _parameters(dep)
    checks.append((dep, dep.call, tuple(dep.dependencies)))
    if not dep.dependencies:
        # Leaf validators already return the keyword dictionary we need.
        async def leaf(request, cache, errors):
            if params is None:
                return None
            args, invalid = params(request)
            errors.extend(invalid)
            return args

        return leaf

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
            if cache is not None and use_cache and call in cache:
                result = cache[call]
            else:
                result = await call(**args) if args else await call()
                if cache is not None:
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


_FALLBACK = object()
_BODY_LIMIT_KEY = getattr(routing, 'MAX_BODY_SIZE_SCOPE_KEY', None)


async def _json_body(request, dep):
    # Leave media type negotiation, body limits and missing-body semantics
    # to the installed FastAPI version. Starlette caches even an empty body.
    if type(request) is not Request or (_BODY_LIMIT_KEY and _BODY_LIMIT_KEY in request.scope):
        return _FALLBACK
    try:
        if not await request.body():
            return _FALLBACK
        if request.headers.get('content-type', '').lower() not in (
            'application/json',
            'application/json; charset=utf-8',
        ):
            return _FALLBACK
        return await request.json()
    except JSONDecodeError as exc:
        error = {
            'type': 'json_invalid',
            'loc': ('body', exc.pos),
            'msg': 'JSON decode error',
            'input': {},
            'ctx': {'error': exc.msg},
        }
        raise RequestValidationError([error], body=exc.doc, endpoint_ctx=_context(request, dep)) from exc
    except routing.HTTPException:
        raise
    except Exception as exc:
        raise routing.HTTPException(status_code=400, detail='There was an error parsing the body') from exc


_ENCODE = object()


def _plain_json(value, depth=0):
    """Copy plain JSON trees without invoking user code. Defer all conversions to FastAPI."""
    kind = type(value)
    if value is None or kind is str or kind is int or kind is bool or kind is float:
        return value
    # Bound speculative work on deeply nested or cyclic values. Take a
    # snapshot so changes to shared containers cannot bypass key filtering.
    if depth >= 8:
        return _ENCODE
    if kind is dict:
        result = {}
        for key, item in value.items():
            if type(key) is not str or key.startswith('_sa'):
                return _ENCODE
            encoded = _plain_json(item, depth + 1)
            if encoded is _ENCODE:
                return _ENCODE
            result[key] = encoded
        return result
    if kind is list:
        items = []
        for item in value:
            encoded = _plain_json(item, depth + 1)
            if encoded is _ENCODE:
                return _ENCODE
            items.append(encoded)
        return items
    return _ENCODE


class _JSONBytesResponse(Response):
    """Starlette response with known media type and an already encoded body."""

    media_type = 'application/json'
    background = None

    def __init__(self, body, status):
        self.status_code = status
        self.body = body
        # Middleware can mutate the list. Only the immutable pair is shared.
        self.raw_headers = [(b'content-length', str(len(body)).encode()), (b'content-type', b'application/json')]


def _handler(route, original, response_class, app):
    dep = route.dependant
    endpoint = dep.call
    checks = []
    solve = _plan(dep, checks) if dep.dependencies else None
    # Only repeated dependencies can produce a cache hit. The first entry
    # describes the endpoint, which is never part of the dependency cache.
    calls = [call for _, call, _ in checks[1:]]
    needs_cache = len(set(calls)) != len(calls)
    params = None if solve else _parameters(dep)
    body_fields = dep.body_params if route.body_field is not None else None
    status = route.status_code or 200
    allow_body = is_body_allowed_for_status_code(status)
    field = route.response_field
    dump_json = field is not None and isinstance(route.response_class, DefaultPlaceholder)
    encode = _simple_json if field is None and response_class is JSONResponse else None
    telemetry = getattr(routing, 'get_telemetry_data', None)

    async def handle(request):
        if telemetry and telemetry() is not None:
            return await original(request)

        body = None
        if body_fields:
            body = await _json_body(request, dep)
            if body is _FALLBACK:
                return await original(request)

        if solve:
            if app.dependency_overrides or not _unchanged(checks):
                return await original(request)
            errors = []
            values = await solve(request, {} if needs_cache else None, errors)
        elif dep.dependencies or dep.call is not endpoint:
            return await original(request)
        elif params:
            values, errors = params(request)
        else:
            values = errors = None

        # FastAPI reads JSON before dependencies, but validates the model
        # after dependencies and path, query, header and cookie parameters.
        if body_fields:
            args, invalid = await utils.request_body_to_args(
                body_fields=body_fields, received_body=body, embed_body_fields=False
            )
            if values is None:
                values, errors = args, invalid
            else:
                values.update(args)
                errors.extend(invalid)
        if errors:
            # Re-entering the original handler would repeat validators and dependencies.
            raise RequestValidationError(errors, body=body, endpoint_ctx=_context(request, dep))
        result = await endpoint(**values) if values else await endpoint()
        if isinstance(result, Response):
            return result

        encoded = dump_json
        if field is None:
            # Let FastAPI filter private SQLAlchemy keys at any depth.
            content = encode(result, b'_sa') if encode is not None else None
            encoded = content is not None
            if not encoded:
                content = _plain_json(result)
                if content is _ENCODE:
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
        if encoded:
            if allow_body and type(content) is bytes:
                return _JSONBytesResponse(content, status)
            response = Response(content, status_code=status, media_type='application/json')
        else:
            response = response_class(content, status_code=status)
        if not allow_body:
            response.body = b''
        return response

    return handle
