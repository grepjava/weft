"""Optional FastAPI handler specialization, exercised over real Weft sockets."""

import asyncio
import inspect
from typing import Annotated

import fastapi
import httpx
import pytest
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Path, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, PlainTextResponse
from fastapi.routing import APIRoute
from pydantic import BaseModel, BeforeValidator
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
    assert app.routes[-2].app is before
    with serve_thread(app) as url, httpx.Client(base_url=url) as client:
        for path in ('/direct', '/included'):
            assert client.get(path).status_code == 403
        app.dependency_overrides[deny] = allow
        for path in ('/direct', '/included'):
            assert client.get(path).json() == 'secret'


def test_skip_complex_and_custom_routes():
    app = FastAPI()

    class Public(BaseModel):
        name: str

    @app.get('/model', response_model=Public)
    async def model():
        return {'name': 'public', 'secret': True}

    @app.post('/body')
    async def body(data: Public):
        return data

    @app.get('/query')
    async def query(q: int):
        return q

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
        assert client.get('/model').json() == {'name': 'public'}
        assert client.post('/body', json={}).status_code == 422
        assert client.get('/query').status_code == 422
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
