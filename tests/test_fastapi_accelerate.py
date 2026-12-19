"""Optional FastAPI handler specialization, exercised over real Weft sockets."""

import asyncio
import inspect
from datetime import date
from enum import Enum
from typing import Annotated

import fastapi
import httpx
import pytest
from fastapi import (
    APIRouter,
    Body,
    Cookie,
    Depends,
    FastAPI,
    Header,
    HTTPException,
    Path,
    Query,
    Request,
    Response,
    Security,
)
from fastapi.exceptions import RequestValidationError, ResponseValidationError
from fastapi.responses import JSONResponse, PlainTextResponse
from fastapi.routing import APIRoute
from pydantic import BaseModel, BeforeValidator, Field, field_serializer
from starlette.background import BackgroundTask

from tests.conftest import serve_thread
from weft.contrib.fastapi import accelerate, acceleration_report, index_routes


def test_accelerate_benchmarker_routes():
    from bench.apps.tb_fastapi import create_user, get_user, index

    app = FastAPI()
    app.get('/')(index)
    app.get('/user/{id}')(get_user)
    app.post('/user')(create_user)
    routes = app.routes[-3:]
    before = [r.app for r in routes]
    schema = app.openapi()
    app.openapi_schema = None

    assert accelerate(app) is app
    after = [r.app for r in routes]
    assert all(a is not b for a, b in zip(before, after, strict=True))
    accelerate(app)
    assert after == [r.app for r in routes]
    assert app.openapi() == schema
    index_routes(app)

    with serve_thread(app) as url, httpx.Client(base_url=url) as client:
        assert client.get('/').content == b''
        assert client.get('/user/00123').content == b'123'
        assert client.get('/user/no').status_code == 422
        assert client.get('/user').status_code == 405
        assert client.post('/user').status_code == 200
        assert client.get('/missing').status_code == 404


def test_validate_once_and_preserve_error_context():
    app = FastAPI()
    seen = []

    def record(value):
        seen.append(value)
        return value

    @app.get('/items/{item}')
    async def item(item: Annotated[int, BeforeValidator(record), Path(gt=0)]):
        seen.append(item)
        return {'id': item}

    @app.exception_handler(RequestValidationError)
    async def invalid(request, exc):
        return JSONResponse([exc.errors(), exc.endpoint_path, exc.endpoint_function, exc.body], status_code=422)

    original = app.routes[-1].app
    with serve_thread(app, root_path='/api') as url, httpx.Client(base_url=url) as client:
        expected = [client.get('/items/' + value).json() for value in ('bad', '0', '01')]
    seen.clear()
    accelerate(app)
    assert app.routes[-1].app is not original
    with serve_thread(app, root_path='/api') as url, httpx.Client(base_url=url) as client:
        actual = [client.get('/items/' + value).json() for value in ('bad', '0', '01')]
    assert actual == expected
    assert seen == ['bad', '0', '01', 1]


def test_response_or_data_without_replaying_endpoint():
    app = FastAPI()
    calls = []
    finished = []

    @app.middleware('http')
    async def header(request, call_next):
        response = await call_next(request)
        response.headers['X-Checked'] = 'yes'
        return response

    @app.get('/{value}', status_code=201)
    async def mixed(value: int):
        calls.append(value)
        await asyncio.sleep(0)
        if value == 0:
            return PlainTextResponse('zero', status_code=202, background=BackgroundTask(finished.append, value))
        if value < 0:
            raise HTTPException(409, 'negative')
        return {'value': value}

    @app.post('/', status_code=204)
    async def empty():
        return None

    @app.get('/text/value', response_class=PlainTextResponse)
    async def plain():
        return 'hello'

    accelerate(app)
    with serve_thread(app) as url, httpx.Client(base_url=url) as client:
        zero = client.get('/0')
        assert (zero.status_code, zero.text, zero.headers['X-Checked']) == (202, 'zero', 'yes')
        one = client.get('/1')
        assert (one.status_code, one.json()) == (201, {'value': 1})
        assert client.get('/-1').status_code == 409
        empty_response = client.post('/')
        assert (empty_response.status_code, empty_response.content) == (204, b'')
        assert client.get('/text/value').text == 'hello'
    assert calls == [0, 1, -1]
    assert finished == [0]


def test_dependencies_and_overrides_remain_enforced():
    async def deny():
        raise HTTPException(403)

    async def allow():
        return 'ok'

    app = FastAPI()
    router = APIRouter()

    @router.get('/included')
    @app.get('/direct', dependencies=[Depends(deny)])
    async def private():
        return 'secret'

    app.include_router(router, dependencies=[Depends(deny)])
    before = app.routes[-2].app
    accelerate(app)
    assert app.routes[-2].app is not before
    with serve_thread(app) as url, httpx.Client(base_url=url) as client:
        for path in ('/direct', '/included'):
            assert client.get(path).status_code == 403
        app.dependency_overrides[deny] = allow
        for path in ('/direct', '/included'):
            assert client.get(path).json() == 'secret'
        app.dependency_overrides.clear()
        assert client.get('/direct').status_code == 403


def test_skip_complex_and_custom_routes():
    app = FastAPI()

    class Public(BaseModel):
        name: str

    async def model():
        return {'name': 'public', 'secret': True}

    @app.post('/body')
    async def body(data: Annotated[Public, Body(embed=True)]):
        return data

    @app.get('/injected')
    async def injected(request: Request, response: Response):
        response.headers['X-Path'] = request.url.path

    @app.get('/sync')
    def sync():
        return 'sync'

    class CustomRoute(APIRoute):
        pass

    app.router.route_class = CustomRoute
    app.get('/custom')(model)
    app.router.route_class = APIRoute
    app.get('/wrapped')(model)

    async def block(scope, receive, send):
        await Response(status_code=401)(scope, receive, send)

    app.routes[-1].app = block
    before = [r.app for r in app.routes]
    accelerate(app)
    assert before == [r.app for r in app.routes]
    report = {row['path']: row for row in acceleration_report(app)['routes']}
    assert all(row['status'] == 'skipped' for row in report.values())
    assert 'embedded' in report['/body']['reason']
    assert 'injected' in report['/injected']['reason']
    assert 'async' in report['/sync']['reason']
    assert report['/custom']['reason'] == 'custom route class'
    assert report['/wrapped']['reason'] == 'wrapped route handler'
    with serve_thread(app) as url, httpx.Client(base_url=url) as client:
        assert client.post('/body', json={}).status_code == 422
        assert client.get('/injected').headers['X-Path'] == '/injected'
        assert client.get('/wrapped').status_code == 401


@pytest.mark.parametrize('indexed', [False, True])
def test_json_body_validation_and_dependency_order(monkeypatch, indexed):
    app = FastAPI()
    seen = []

    def record(value):
        seen.append(('validate', value))
        return value

    class Item(BaseModel):
        count: Annotated[int, BeforeValidator(record), Field(gt=0)]

    async def authorize(token: Annotated[str, Header()]):
        seen.append(('authorize', token))
        if token != 'ok':
            raise HTTPException(403)
        return token

    @app.post('/items/{uid}', status_code=201, response_model=Item)
    async def create(uid: int, item: Item, q: int, token: Annotated[str, Depends(authorize)]):
        seen.append(('create', uid, q, token))
        return {'count': item.count, 'hidden': True}

    @app.exception_handler(RequestValidationError)
    async def invalid(request, exc):
        return JSONResponse([exc.errors(), exc.body, exc.endpoint_path, exc.endpoint_function], status_code=422)

    def exercise():
        seen.clear()
        with serve_thread(app, root_path='/api') as url, httpx.Client(base_url=url) as client:

            def post(data, path='/items/1?q=2', token='ok'):
                response = client.post(path, headers={'content-type': 'application/json', 'token': token}, content=data)
                return response.status_code, response.content

            responses = [
                post(b'{"count":"3"}'),
                post(b'{"count":0}', '/items/bad?q=x'),
                post(b'{"count":4}', token='denied'),
                post(b'{bad', token='denied'),
                post(b'null'),
                post(b'[]'),
                post(b'\xff'),
            ]
            return responses, seen.copy()

    expected = exercise()
    assert [status for status, _ in expected[0]] == [201, 422, 403, 422, 422, 422, 400]
    accelerate(app)
    if indexed:
        index_routes(app)
    assert acceleration_report(app)['routes'][0]['status'] == 'accelerated'

    standard = fastapi.routing.solve_dependencies
    requests = []

    async def track(**kwargs):
        if isinstance(kwargs.get('request'), Request):
            requests.append(kwargs['request'].url.path)
        return await standard(**kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(fastapi.routing, 'solve_dependencies', track)
        assert exercise() == expected
        assert requests == []
    app.dependency_overrides[authorize] = lambda: 'override'
    with serve_thread(app) as url:
        response = httpx.post(url + '/items/4?q=1', json={'count': 5})
        assert (response.status_code, response.json()) == (201, {'count': 5})
        assert seen.count(('create', 4, 1, 'override')) == 1


@pytest.mark.parametrize('strict', [False, True])
def test_optional_json_body_and_media_types(strict):
    app = FastAPI(strict_content_type=strict)

    @app.post('/')
    async def data(value: Annotated[dict | None, Body()] = None):
        return value

    def exercise():
        with serve_thread(app) as url, httpx.Client(base_url=url) as client:
            results = []
            for content_type in (
                None,
                'application/json',
                'Application/JSON; charset=UTF-8',
                'application/vnd.api+json',
                'text/plain',
            ):
                headers = {'content-type': content_type} if content_type else {}
                for data in (b'', b'null', b'{"id":42}', b'{'):
                    response = client.post('/', headers=headers, content=data)
                    results.append((response.status_code, response.content))
            return results

    expected = exercise()
    accelerate(app)
    assert acceleration_report(app)['routes'][0]['status'] == 'accelerated'
    assert exercise() == expected


def test_body_dependencies_and_multiple_bodies_keep_standard_handler():
    app = FastAPI()

    async def payload(data: dict):
        return data

    @app.post('/dep')
    async def depends(data: Annotated[dict, Depends(payload)]):
        return data

    @app.post('/multiple')
    async def multiple(first: dict, second: dict):
        return [first, second]

    before = [r.app for r in app.routes]
    accelerate(app)
    assert before == [r.app for r in app.routes]
    with serve_thread(app) as url:
        assert httpx.post(url + '/dep', json={'ok': True}).json() == {'ok': True}
        assert httpx.post(url + '/multiple', json={'first': {}, 'second': {}}).json() == [{}, {}]


@pytest.mark.skipif('max_body_size' not in inspect.signature(FastAPI).parameters, reason='no app body limit')
def test_json_body_app_limit():
    app = FastAPI(max_body_size=8)

    @app.post('/')
    async def data(value: dict):
        return value

    accelerate(app)
    # Some versions enforce the app limit by wrapping the router itself.
    if app.router.middleware_stack != app.router.app:
        with pytest.raises(ValueError, match='unwrapped router'):
            index_routes(app)
    else:
        index_routes(app)
    with serve_thread(app) as url:
        assert httpx.post(url + '/', json={}).json() == {}
        headers = {'content-type': 'application/json'}
        response = httpx.post(url + '/', content=iter([b'{"id":', b'123}']), headers=headers)
        assert response.status_code == 413


def test_active_telemetry_uses_original_handler():
    telemetry = pytest.importorskip('fastapi.telemetry')
    from opentelemetry.trace import ProxyTracerProvider

    app = FastAPI(telemetry={'tracer_provider': ProxyTracerProvider()})

    @app.get('/{item}')
    async def item(item: int):
        return telemetry.get_telemetry_data().values

    accelerate(app)
    index_routes(app)
    with serve_thread(app) as url:
        assert httpx.get(url + '/42').json() == {'item': 42}


@pytest.mark.skipif('max_body_size' not in inspect.signature(FastAPI.post).parameters, reason='no route body limit')
def test_route_body_limit():
    app = FastAPI()

    @app.post('/', max_body_size=1)
    async def index():
        return 'ok'

    original = app.routes[-1].app
    accelerate(app)
    index_routes(app)
    assert app.routes[-1].app is original
    with serve_thread(app) as url:
        assert httpx.post(url + '/', content=b'xx').status_code == 413


def test_unknown_fastapi_version_is_unchanged(monkeypatch):
    app = FastAPI()

    @app.get('/')
    async def index():
        return 'ok'

    original = app.routes[-1].app
    monkeypatch.setattr(fastapi, '__version__', '1.0.0')
    assert acceleration_report(app) == {'fastapi_version': '1.0.0', 'supported': False, 'routes': []}
    assert accelerate(app) is app
    assert app.routes[-1].app is original


def test_nested_dependencies_validation_and_caching():
    app = FastAPI()
    calls = []

    def record(value):
        calls.append(('validate', value))
        return value

    async def auth(token: Annotated[str, Header(alias='X-Token'), BeforeValidator(record)]):
        calls.append(('auth', token))
        if token == 'bad':
            raise HTTPException(401, headers={'WWW-Authenticate': 'Bearer'})
        return token

    async def page(
        user: Annotated[str, Depends(auth)],
        limit: Annotated[int, Query(gt=0)],
        session: Annotated[int, Cookie()],
    ):
        calls.append(('page', user, limit, session))
        return limit

    async def sibling():
        calls.append('sibling')

    @app.get('/items/{item}', dependencies=[Depends(auth)])
    async def items(
        item: int,
        size: Annotated[int, Depends(page)],
        check: Annotated[None, Depends(sibling)],
        user: Annotated[str, Depends(auth)],
        tags: Annotated[list[int], Query(alias='tag')],
    ):
        calls.append('endpoint')
        return [item, size, user, tags]

    def exercise():
        results = []
        calls.clear()
        with serve_thread(app) as url, httpx.Client(base_url=url) as client:
            for path, token in (
                ('1?tag=2&tag=3&limit=4', 'one'),
                ('2?limit=3&tag=4', 'two'),
                ('3?tag=2&limit=3', 'bad'),
                ('oops?tag=no&limit=-1', 'one'),
                ('oops', None),
            ):
                headers = {'X-Token': token, 'cookie': 'session=7'} if token else {}
                r = client.get('/items/' + path, headers=headers)
                results.append((r.status_code, r.content, r.headers.get('www-authenticate'), calls.copy()))
                calls.clear()
        return results

    original = app.routes[-1].app
    expected = exercise()
    assert expected[0][1] == b'[1,4,"one",[2,3]]'
    assert expected[0][-1].count(('auth', 'one')) == 1
    assert [r[0] for r in expected] == [200, 200, 401, 422, 422]
    accelerate(app)
    assert app.routes[-1].app is not original
    assert exercise() == expected


def test_uncached_dependencies_and_nested_override():
    app = FastAPI()
    calls = []

    async def counter():
        calls.append('call')
        return len(calls)

    async def parent(value: Annotated[int, Depends(counter)]):
        return value

    async def deny():
        raise HTTPException(403)

    @app.get('/')
    async def index(
        first: Annotated[int, Depends(counter, use_cache=False)],
        second: Annotated[int, Depends(parent)],
        third: Annotated[int, Depends(counter, use_cache=False)],
        fourth: Annotated[int, Depends(counter)],
    ):
        return [first, second, third, fourth]

    original = app.routes[-1].app
    accelerate(app)
    assert app.routes[-1].app is not original
    with serve_thread(app) as url, httpx.Client(base_url=url) as client:
        assert client.get('/').json() == [1, 1, 2, 1]
        assert client.get('/').json() == [3, 3, 4, 3]
        app.dependency_overrides[counter] = deny
        assert client.get('/').status_code == 403
        assert len(calls) == 4


def test_unsupported_dependency_keeps_entire_route():
    app = FastAPI()

    async def resource():
        yield 'open'

    async def nested(value: Annotated[str, Depends(resource)]):
        return value

    def sync():
        return 'sync'

    async def injected(request: Request):
        return request.url.path

    async def scoped():
        return 'ok'

    async def index():
        return 'ok'

    dependencies = [
        Depends(nested),
        Depends(sync),
        Depends(injected),
        Depends(scoped, scope='function'),
        Security(scoped, scopes=['read']),
    ]
    if 'max_concurrency' in inspect.signature(Depends).parameters:
        dependencies.append(Depends(scoped, max_concurrency=1))
    for i, dependency in enumerate(dependencies):
        app.get(f'/{i}', dependencies=[dependency])(index)

    before = [r.app for r in app.routes]
    accelerate(app)
    assert before == [r.app for r in app.routes]


def test_model_serialization_and_errors_match_fastapi():
    app = FastAPI()
    calls = []

    class Public(BaseModel):
        name: str = Field(serialization_alias='displayName')
        hidden: str
        missing: str = 'default'
        nullable: str | None = None
        count: int = 0

        @field_serializer('name')
        def uppercase(self, value):
            calls.append(value)
            return value.upper()

    @app.exception_handler(ResponseValidationError)
    async def invalid(request, exc):
        return JSONResponse([exc.errors(), exc.body, exc.endpoint_path, exc.endpoint_function], status_code=500)

    @app.get(
        '/default',
        response_model=Public,
        status_code=201,
        response_model_exclude={'hidden'},
        response_model_exclude_unset=True,
        response_model_exclude_defaults=True,
        response_model_exclude_none=True,
    )
    @app.get(
        '/explicit',
        response_model=Public,
        response_class=JSONResponse,
        response_model_by_alias=False,
        response_model_include={'name', 'count'},
    )
    async def model(mode: str = 'ok'):
        if mode == 'invalid':
            return {'name': 42}
        if mode == 'direct':
            return PlainTextResponse('direct', status_code=202)
        return {'name': 'alice', 'hidden': 'private', 'secret': 'private', 'nullable': None, 'count': 0}

    def exercise():
        calls.clear()
        results = []
        with serve_thread(app, root_path='/api') as url, httpx.Client(base_url=url) as client:
            for path in ('/default', '/explicit'):
                for mode in ('ok', 'invalid', 'direct'):
                    r = client.get(path, params={'mode': mode})
                    results.append((r.status_code, r.content, r.headers['content-type']))
        assert calls == ['alice', 'alice']
        return results

    routes = app.routes[-2:]
    before = [r.app for r in routes]
    expected = exercise()
    assert expected[0][:2] == (201, b'{"displayName":"ALICE"}')
    assert expected[3][:2] == (200, b'{"name":"ALICE","count":0}')
    assert [r[0] for r in expected] == [201, 500, 202, 200, 500, 202]
    accelerate(app)
    assert all(r.app is not old for r, old in zip(routes, before, strict=True))
    assert exercise() == expected


def test_scalar_query_defaults_duplicates_and_errors():
    app = FastAPI()
    calls = []

    def record(value):
        calls.append(value)
        return value

    @app.get('/')
    async def query(value: Annotated[int, BeforeValidator(record), Query(ge=1)], enabled: bool = False):
        return [value, enabled]

    def exercise():
        calls.clear()
        results = []
        with serve_thread(app) as url, httpx.Client(base_url=url) as client:
            for query in ('value=1&value=2&enabled=yes', 'value=3', 'value=0&enabled=bad', 'value=&enabled=', ''):
                r = client.get('/?' + query)
                results.append((r.status_code, r.content))
        assert calls == ['2', '3', '0', '']
        return results

    original = app.routes[-1].app
    expected = exercise()
    assert expected[:2] == [(200, b'[2,true]'), (200, b'[3,false]')]
    accelerate(app)
    assert app.routes[-1].app is not original
    assert exercise() == expected


def test_changed_route_metadata_cannot_remove_response_filter():
    app = FastAPI()

    @app.get('/', response_model=dict[str, str], response_model_exclude={'secret'})
    async def index():
        return {'name': 'alice', 'secret': 'private'}

    route = app.routes[-1]
    original = route.app
    route.response_model_exclude = None
    accelerate(app)
    assert route.app is original
    with serve_thread(app) as url:
        assert httpx.get(url + '/').json() == {'name': 'alice'}


def test_inclusions_keep_distinct_auth_prefixes_and_response_classes():
    app = FastAPI()
    shared = APIRouter()
    private = APIRouter()
    calls = []

    async def authorize(tenant: int, token: Annotated[str, Header()] = ''):
        calls.append(('auth', tenant, token))
        if token != f'key-{tenant}':
            raise HTTPException(403)

    async def allow():
        calls.append('override')

    @shared.get('/items/{item}')
    async def get_item(item: int):
        calls.append(('item', item))
        return str(item)

    @app.exception_handler(RequestValidationError)
    async def invalid(request, exc):
        return JSONResponse([exc.errors(), exc.endpoint_path], status_code=422)

    app.include_router(shared, prefix='/public')
    private.include_router(shared, prefix='/private', default_response_class=PlainTextResponse)
    app.include_router(private, prefix='/tenant/{tenant}', dependencies=[Depends(authorize)])
    source = shared.routes[0].app
    branches = app.router.routes[-2:]
    contexts = [next(branch.effective_route_contexts()) for branch in branches]
    before = [getattr(ctx, 'app', None) for ctx in contexts]
    schema = app.openapi()

    def exercise():
        calls.clear()
        with serve_thread(app, root_path='/api') as url, httpx.Client(base_url=url) as client:
            path = '/tenant/3/private/items/'
            public = client.get('/public/items/7')
            assert (public.content, public.headers['content-type']) == (b'"7"', 'application/json')
            assert client.get(path + '7').status_code == 403
            assert client.get(path + '7', headers={'token': 'key-4'}).status_code == 403
            allowed = client.get(path + '7', headers={'token': 'key-3'})
            assert allowed.content == b'7' and allowed.headers['content-type'].startswith('text/plain')
            invalid = client.get(path + 'no', headers={'token': 'key-3'})
            assert invalid.status_code == 422
            assert invalid.json()[1] == 'GET /api/tenant/{tenant}/private/items/{item}'
            assert client.post(path + '7').status_code == 405
            app.dependency_overrides[authorize] = allow
            assert client.get(path + '8').content == b'8'
            app.dependency_overrides.clear()
            assert client.get(path + '8').status_code == 403
            assert client.get('/public/items/9').content == b'"9"'
            return calls.copy(), invalid.content

    expected = exercise()
    accelerate(app)
    after = [getattr(ctx, 'app', None) for ctx in contexts]
    for old, new in zip(before, after, strict=True):
        if old is None:
            assert new is None
        else:
            assert new is not old
    accelerate(app)
    assert after == [getattr(ctx, 'app', None) for ctx in contexts]
    assert shared.routes[0].app is source
    app.openapi_schema = None
    assert app.openapi() == schema
    assert exercise() == expected


@pytest.mark.skipif(
    'max_body_size' not in inspect.signature(FastAPI.include_router).parameters, reason='no router limit'
)
def test_inherited_body_limit_stays_on_included_handler():
    app = FastAPI()
    router = APIRouter()

    @router.post('/')
    async def index():
        return 'ok'

    app.include_router(router, prefix='/limited', max_body_size=1)
    app.include_router(router, prefix='/unlimited')
    limited, unlimited = (next(branch.effective_route_contexts()) for branch in app.router.routes[-2:])
    original = limited.app, unlimited.app
    accelerate(app)
    assert limited.app is original[0]
    assert unlimited.app is not original[1]
    rows = acceleration_report(app)['routes']
    assert rows[0]['reason'] == 'body limit'
    assert rows[1]['status'] == 'accelerated'
    with serve_thread(app) as url, httpx.Client(base_url=url) as client:
        assert client.post('/limited/', content=b'xx').status_code == 413
        assert client.post('/unlimited/', content=b'xx').json() == 'ok'


def test_report_is_read_only_and_tracks_included_handlers():
    app = FastAPI()
    shared = APIRouter()
    nested = APIRouter()

    def token():
        raise AssertionError('report must not call dependencies')

    @app.api_route('/direct', methods=['PUT', 'GET'])
    @shared.get('/items')
    async def items():
        raise AssertionError('report must not call endpoints')

    @app.get('/private', dependencies=[Depends(token)])
    async def private():
        pass

    nested.include_router(shared, prefix='/nested')
    app.include_router(nested, prefix='/api')
    ctx = next(app.router.routes[-1].effective_route_contexts())
    original = getattr(ctx, 'app', None)
    direct = app.router.routes[-3]
    handler = direct.app
    report = acceleration_report(app)
    assert report['supported'] and report['fastapi_version'] == fastapi.__version__
    first, second, third = report['routes']
    assert first == {'path': '/direct', 'methods': ['GET', 'PUT'], 'status': 'eligible', 'reason': None}
    assert second['status'] == 'skipped' and 'dependency token' in second['reason']
    assert third['path'] == '/api/nested/items'
    assert third['status'] == ('eligible' if original else 'skipped')
    assert direct.app is handler and getattr(ctx, 'app', None) is original
    accelerate(app)
    after = acceleration_report(app)
    assert after['routes'][0]['status'] == 'accelerated'
    assert after['routes'][1] == second
    if original:
        assert after['routes'][2]['status'] == 'accelerated'
    else:
        assert 'per request' in after['routes'][2]['reason']
    assert acceleration_report(app) == after


def test_plain_json_and_fastapi_conversions_match():
    app = FastAPI()
    calls = []

    class Colour(str, Enum):
        RED = 'red'

    class Item(BaseModel):
        name: str = Field(serialization_alias='label')

        @field_serializer('name')
        def uppercase(self, value):
            calls.append(value)
            return value.upper()

    @app.get('/{case}')
    async def data(case: str):
        calls.append(case)
        if case == 'simple':
            return [{'unicode': '雪🌲', 'values': [True, False, None, -0.0, 2**80, 'a\nb']}, [], {}]
        if case == 'filtered':
            return {'ok': [{'_sa_instance_state': 'private', 'kept': 1}], '_safe': 2}
        if case == 'deep':
            result = {'_sa_private': 'hidden'}
            for _ in range(12):
                result = [result]
            return result
        if case == 'keys':
            return {1: 'one', '1': 'last', None: [Colour.RED, date(2026, 1, 1)]}
        return {'items': [Item(name='widget')], 'tuple': (1, 2)}

    def exercise():
        calls.clear()
        with serve_thread(app) as url, httpx.Client(base_url=url) as client:
            responses = [client.get('/' + case) for case in ('simple', 'filtered', 'deep', 'keys', 'model')]
        assert all(r.status_code == 200 for r in responses)
        assert calls == ['simple', 'filtered', 'deep', 'keys', 'model', 'widget']
        return [r.content for r in responses]

    expected = exercise()
    assert expected[1] == b'{"ok":[{"kept":1}]}'
    assert b'hidden' not in expected[2]
    accelerate(app)
    assert acceleration_report(app)['routes'][0]['status'] == 'accelerated'
    assert exercise() == expected


def test_scalar_defaults_and_optional_headers_match():
    app = FastAPI()
    calls = []

    def record(value):
        calls.append(value)
        return value

    async def auth(authorization: Annotated[str | None, Header(), BeforeValidator(record)] = None):
        return authorization

    @app.get('/')
    async def query(
        q: Annotated[int, BeforeValidator(record)],
        token: Annotated[str | None, Depends(auth)],
        size: Annotated[int, BeforeValidator(record), Query(validate_default=True)] = 10,
    ):
        return [q, token, size]

    def exercise():
        calls.clear()
        with serve_thread(app) as url, httpx.Client(base_url=url) as client:
            responses = [
                client.get('/?q=1', headers=[('authorization', 'first'), ('authorization', 'second')]),
                client.get('/?q=2&size=4'),
                client.get('/?size=bad'),
                client.get('/?q=bad'),
            ]
        assert [r.status_code for r in responses] == [200, 200, 422, 422]
        return [r.content for r in responses], calls.copy()

    expected = exercise()
    accelerate(app)
    assert acceleration_report(app)['routes'][0]['status'] == 'accelerated'
    assert exercise() == expected


def test_scalar_groups_with_aliased_and_repeated_values():
    app = FastAPI()

    @app.get('/{item}')
    async def read(
        item: int,
        tags: Annotated[list[int], Query(alias='tag')],
        x_token: Annotated[str, Header()],
        session: Annotated[int, Cookie()],
    ):
        return [item, tags, x_token, session]

    def exercise():
        with serve_thread(app) as url, httpx.Client(base_url=url) as client:
            valid = client.get('/3?tag=4&tag=5', headers={'x-token': 'abc', 'cookie': 'session=6'})
            assert valid.json() == [3, [4, 5], 'abc', 6]
            invalid = client.get('/bad?tag=no', headers={'x_token': 'wrong', 'cookie': 'session=bad'})
            assert invalid.status_code == 422
            assert [error['loc'][0] for error in invalid.json()['detail']] == ['path', 'query', 'header', 'cookie']
            return valid.content, invalid.content

    expected = exercise()
    accelerate(app)
    assert acceleration_report(app)['routes'][0]['status'] == 'accelerated'
    assert exercise() == expected


def test_native_scalar_query_matches_starlette():
    from itertools import product

    from starlette.datastructures import QueryParams

    from weft._weft import _simple_query

    parts = (b'', b'q', b'q=', b'=v', b'q=1', b'q=2=3', b'x=a;b', b'x=\x00')
    for fields in product(parts, repeat=3):
        query = b'&'.join(fields)
        assert _simple_query(query) == dict(QueryParams(query))
    for query in (b'q=abc+def', b'q=%2B', b'%71=1', b'q=1&x=%', b'q=\xff', 'q=1', bytearray(b'q=1')):
        assert _simple_query(query) is None
    with pytest.raises(TypeError):
        _simple_query()


def test_encoded_query_and_multiple_dependencies_use_starlette_semantics():
    app = FastAPI()

    async def many(q: Annotated[list[str], Query()]):
        return q

    async def last(q: str):
        return q

    @app.get('/scalar')
    async def scalar(q: str):
        return q

    @app.get('/both')
    async def both(first: Annotated[str, Depends(last)], values: Annotated[list[str], Depends(many)], q: str):
        return [first, values, q]

    def exercise():
        with serve_thread(app) as url, httpx.Client(base_url=url) as client:
            return [
                client.get(path + '?' + query).content
                for path in ('/scalar', '/both')
                for query in ('q=1&q=2', 'q=1&q', 'q=a=b', 'q=first&%71=last', 'q=a+b%2B', 'q=%FF', 'x=1')
            ]

    expected = exercise()
    assert expected[0] == b'"2"'
    assert expected[7] == b'["2",["1","2"],"2"]'
    accelerate(app)
    assert all(r['status'] == 'accelerated' for r in acceleration_report(app)['routes'])
    assert exercise() == expected


def test_native_json_matches_starlette_bytes():
    from weft._weft import _simple_json

    escapes = ''.join(chr(i) for i in range(128)) + '雪🌲\u2028\u2029'
    data = {
        escapes: [escapes, '', None, True, False, {}, []],
        'numbers': [-(2**63), -1, 0, 2**63 - 1, -0.0, 1.0, 1e-5, 1e20, 5e-324, 1.7976931348623157e308],
        'nested': [{'name': 'a"b\\c', 'items': [1, 2, 3]}],
    }
    for value in [data, escapes, None, True, False, 0, -1.0, {}, [], *data.values()]:
        assert _simple_json(value, b'_sa') == JSONResponse(value).body
    assert _simple_json({'_sa': 1}, b'private') == b'{"_sa":1}'
    assert _simple_json({'items': [{'private_state': 1}]}, b'private') is None


def test_native_json_falls_back_without_converting_values():
    from weft._weft import _simple_json

    class CustomList(list):
        def __iter__(self):
            raise AssertionError('unexpected iteration')

    class CustomKey(str):
        pass

    class CustomInt(int):
        def __int__(self):
            raise AssertionError('unexpected conversion')

    cycle = []
    cycle.append(cycle)
    for value in [
        cycle,
        (1, 2),
        CustomList(),
        CustomInt(42),
        {CustomKey('key'): 2},
        {3: 4},
        {'rows': [{'ok': 1, '_sa_state': 'hidden'}]},
        'bad\ud800',
        {'\udcff': 1},
        2**63,
        -(2**63) - 1,
        float('inf'),
        float('-inf'),
        float('nan'),
        object(),
    ]:
        assert _simple_json(value, b'_sa') is None

    deep = 1
    for _ in range(8):
        deep = [deep]
    assert _simple_json(deep, b'_sa') == JSONResponse(deep).body
    assert _simple_json([deep], b'_sa') is None
    assert _simple_json('a' * (2**20 - 2), b'_sa') == b'"' + b'a' * (2**20 - 2) + b'"'
    assert _simple_json('\0' * 200_000, b'_sa') is None
    with pytest.raises(TypeError):
        _simple_json({}, '_sa')


def test_native_json_used_only_for_plain_responses(monkeypatch):
    from weft.contrib import _fastapi

    app = FastAPI()
    seen = []
    native = _fastapi._simple_json

    def track(value, prefix):
        result = native(value, prefix)
        seen.append(result)
        return result

    @app.get('/plain', response_class=JSONResponse, status_code=201)
    async def plain():
        return {'name': '雪', 'items': [True, 1.5, None]}

    @app.get('/model', response_model=dict[str, int])
    async def model():
        return {'id': '42'}

    @app.get('/direct')
    async def direct():
        return JSONResponse({'_sa': 'explicit'})

    @app.get('/text', response_class=PlainTextResponse)
    async def text():
        return 'ok'

    @app.get('/private')
    async def private():
        return {'nested': [{'_sa_secret': 1, 'visible': 2}]}

    @app.get('/empty', status_code=204)
    async def empty():
        return None

    def exercise():
        with serve_thread(app) as url, httpx.Client(base_url=url) as client:
            responses = [client.get('/' + path) for path in ('plain', 'model', 'direct', 'text', 'private', 'empty')]
        return [
            (r.status_code, r.headers.get('content-type'), r.headers.get('content-length'), r.content)
            for r in responses
        ]

    expected = exercise()
    monkeypatch.setattr(_fastapi, '_simple_json', track)
    accelerate(app)
    assert exercise() == expected
    assert seen == [b'{"name":"\xe9\x9b\xaa","items":[true,1.5,null]}', None, b'null']


def _track_matches(route, matches):
    pattern = route.path_regex

    class CountMatches:
        def match(self, path):
            matches.append(path)
            return pattern.match(path)

    route.path_regex = CountMatches()


def test_indexed_scope_and_headers_are_request_local():
    app = FastAPI()
    calls = []

    @app.get('/items/{item:int}', status_code=201)
    async def get_item(item: int):
        calls.append(item)
        return {'item': item}

    route = app.routes[-1]
    matches = []
    _track_matches(route, matches)
    accelerate(app)
    index_routes(app)

    async def exercise():
        parent = {'tenant': 'acme', 'item': 'parent'}
        for i in (1, 42):
            path = f'/items/00{i}'
            scope = {
                'type': 'http',
                'method': 'GET',
                'path': path,
                'headers': [],
                'query_string': b'',
                'path_params': parent,
            }
            messages = []

            async def send(message, messages=messages):
                messages.append(message)

            await app(scope, None, send)
            assert scope['endpoint'] is get_item and scope['route'] is route
            assert scope['router'] is app.router
            assert scope['path_params'] == {'tenant': 'acme', 'item': i}
            assert parent['item'] == 'parent'
            start, end = messages
            expected = JSONResponse({'item': i}, status_code=201)
            assert start == {'type': 'http.response.start', 'status': 201, 'headers': expected.raw_headers}
            assert end == {'type': 'http.response.body', 'body': expected.body}
            start['headers'].append((b'x-fresh', b'1'))

    asyncio.run(exercise())
    assert calls == [1, 42]
    assert matches == ['/items/001', '/items/0042']


def test_simple_dispatch_cleanup_and_exception_order():
    app = FastAPI()
    events = []
    current = {}

    async def cleanup():
        events.append('cleanup')

    async def background():
        events.append('background')

    class Custom(Response):
        async def __call__(self, scope, receive, send):
            events.append('response')
            scope['fastapi_inner_astack'].push_async_callback(cleanup)
            await super().__call__(scope, receive, send)

    @app.get('/{mode}')
    async def endpoint(mode: str):
        current['fastapi_function_astack'].callback(events.append, 'function')
        current['fastapi_inner_astack'].callback(events.append, 'request')
        if mode == 'fail':
            raise HTTPException(status_code=409)
        return Custom('ok', background=BackgroundTask(background))

    @app.exception_handler(409)
    async def conflict(request, exc):
        events.append('handler')
        assert request.scope is current
        return PlainTextResponse('conflict', status_code=409)

    async def exercise():
        for mode in ('ok', 'fail'):
            events.clear()
            current.clear()
            current.update(type='http', method='GET', path='/' + mode, query_string=b'', headers=[])
            messages = []

            async def send(message, messages=messages):
                messages.append(message)

            await app(current, None, send)
            if mode == 'fail':
                assert events == ['function', 'request', 'handler']
                assert messages[0]['status'] == 409
            else:
                assert events == ['function', 'response', 'background', 'cleanup', 'request']
                assert messages[0]['status'] == 200

    asyncio.run(exercise())
    accelerate(app)
    index_routes(app)
    asyncio.run(exercise())


def test_simple_dispatch_cannot_send_second_response_on_background_error():
    app = FastAPI()

    async def fail():
        raise HTTPException(status_code=409)

    @app.get('/')
    async def endpoint():
        return PlainTextResponse('done', background=BackgroundTask(fail))

    accelerate(app)
    index_routes(app)
    messages = []

    async def send(message):
        messages.append(message)

    scope = {'type': 'http', 'method': 'GET', 'path': '/', 'headers': [], 'query_string': b''}
    with pytest.raises(RuntimeError, match='response already started'):
        asyncio.run(app(scope, None, send))
    assert len(messages) == 2
    assert messages[1]['body'] == b'done'


def test_indexed_body_and_dependency_routes_reuse_match():
    app = FastAPI()
    matches = []

    async def tenant(tenant_id: int):
        return tenant_id

    @app.get('/tenants/{tenant_id}')
    async def read(value: Annotated[int, Depends(tenant)]):
        return value

    @app.post('/items/{item_id}')
    async def write(item_id: int, data: dict):
        return [item_id, data]

    for route in app.routes[-2:]:
        _track_matches(route, matches)
    accelerate(app)
    index_routes(app)
    with serve_thread(app) as url, httpx.Client(base_url=url) as client:
        assert client.get('/tenants/007').json() == 7
        assert client.post('/items/02', json={'x': 3}).json() == [2, {'x': 3}]
        assert client.get('/tenants/bad').status_code == 422
    assert matches == ['/tenants/007', '/items/02', '/tenants/bad']


def test_indexed_dependency_override_can_register_cleanup():
    app = FastAPI()
    events = []

    async def dependency():
        raise AssertionError('expected the override')

    async def override():
        events.append('enter')
        try:
            yield 'allowed'
        finally:
            events.append('exit')

    @app.get('/')
    async def endpoint(value: Annotated[str, Depends(dependency)]):
        events.append(value)
        return {'value': value}

    accelerate(app)
    index_routes(app)
    app.dependency_overrides[dependency] = override

    async def send(message):
        if message['type'] == 'http.response.body':
            events.append(message['body'])

    scope = {'type': 'http', 'method': 'GET', 'path': '/', 'headers': [], 'query_string': b''}
    asyncio.run(app(scope, None, send))
    assert events == ['enter', 'allowed', b'{"value":"allowed"}', 'exit']
