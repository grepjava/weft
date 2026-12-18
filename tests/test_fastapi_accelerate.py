"""Optional FastAPI handler specialization, exercised over real Weft sockets."""

import asyncio
import inspect
from typing import Annotated

import fastapi
import httpx
import pytest
from fastapi import APIRouter, Cookie, Depends, FastAPI, Header, HTTPException, Path, Query, Request, Response, Security
from fastapi.exceptions import RequestValidationError, ResponseValidationError
from fastapi.responses import JSONResponse, PlainTextResponse
from fastapi.routing import APIRoute
from pydantic import BaseModel, BeforeValidator, Field, field_serializer
from starlette.background import BackgroundTask

from tests.conftest import serve_thread
from weft.contrib.fastapi import accelerate, index_routes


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
    async def body(data: Public):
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
    with serve_thread(app) as url, httpx.Client(base_url=url) as client:
        assert client.post('/body', json={}).status_code == 422
        assert client.get('/injected').headers['X-Path'] == '/injected'
        assert client.get('/wrapped').status_code == 401


def test_active_telemetry_uses_original_handler():
    telemetry = pytest.importorskip('fastapi.telemetry')
    from opentelemetry.trace import ProxyTracerProvider

    app = FastAPI(telemetry={'tracer_provider': ProxyTracerProvider()})

    @app.get('/{item}')
    async def item(item: int):
        return telemetry.get_telemetry_data().values

    accelerate(app)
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
