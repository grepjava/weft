"""Explicit prototype tests. Run python -m pytest -q bench/native_get/parity.py."""

import asyncio
from datetime import date
from typing import Annotated

import httpx
import pytest
from fastapi import Depends, FastAPI, HTTPException, Path, Request
from fastapi.responses import JSONResponse, PlainTextResponse
from starlette.background import BackgroundTask

from bench.native_get import _get_plan, install


def test_execution_and_fallbacks(monkeypatch):
    app = FastAPI()
    calls = []
    hits = []
    invoke = _get_plan.invoke

    def track(endpoint, binding, scope):
        hits.append(scope['path'])
        assert scope['endpoint'] is endpoint and scope['route'].endpoint is endpoint
        assert scope['router'] is app.router
        return invoke(endpoint, binding, scope)

    monkeypatch.setattr(_get_plan, 'invoke', track)

    @app.middleware('http')
    async def middleware(request, call_next):
        response = await call_next(request)
        response.headers['x-middleware'] = 'present'
        return response

    async def auth():
        raise HTTPException(403)

    @app.get('/user/private', dependencies=[Depends(auth)])
    async def private():
        raise AssertionError('authorization skipped')

    async def finished():
        calls.append('finished')

    @app.get('/user/{uid}')
    async def user(uid: Annotated[int, Path(gt=0)]):
        calls.append(uid)
        await asyncio.sleep(0)
        if uid == 2:
            raise HTTPException(409)
        if uid == 3:
            return PlainTextResponse('ok', background=BackgroundTask(finished))
        return {'id': uid}

    @app.get('/user/later')
    async def later():
        raise AssertionError('earlier route takes precedence')

    @app.exception_handler(409)
    async def conflict(request, exc):
        return JSONResponse(request.path_params, status_code=409)

    @app.get('/')
    async def root():
        calls.append('root')
        return {'when': date(2026, 1, 2), '_sa_hidden': 42}

    @app.get('/request')
    async def injected(request: Request):
        return request.method

    async def exercise():
        calls.clear()
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url='http://test') as client:
            results = []
            for path in (
                '/',
                '/user/01',
                '/user/2',
                '/user/3',
                '/user/0',
                '/user/later',
                '/user/private',
                '/user/1/',
                '/user/%C3%A9',
                '/user/1%0A',
                '/request',
                '/unknown',
            ):
                r = await client.get(path)
                results.append((r.status_code, dict(r.headers), r.content))
            r = await client.post('/user/1')
            results.append((r.status_code, dict(r.headers), r.content))
            assert all(row[1]['x-middleware'] == 'present' for row in results)
            return results, calls.copy()

    expected = asyncio.run(exercise())
    # FastAPI accepts the trailing newline on the final numeric value.
    assert expected[1] == ['root', 1, 2, 3, 'finished', 1]
    assert install(app) == ('/user/{uid}', '/')
    assert asyncio.run(exercise()) == expected
    assert hits == ['/', '/user/01', '/user/2', '/user/3', '/user/0', '/user/later']


def test_concurrent_paths():
    app = FastAPI()

    @app.get('/{value}')
    async def echo(value: str):
        await asyncio.sleep(0)
        return {'value': value}

    assert install(app) == ('/{value}',)

    async def exercise():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
            replies = await asyncio.gather(*(client.get(f'/{i}') for i in range(100)))
            assert [r.json() for r in replies] == [{'value': str(i)} for i in range(100)]

    asyncio.run(exercise())


def test_active_telemetry():
    telemetry = pytest.importorskip('fastapi.telemetry')
    from opentelemetry.trace import ProxyTracerProvider

    app = FastAPI(telemetry={'tracer_provider': ProxyTracerProvider()})

    @app.get('/{value}')
    async def echo(value: int):
        return telemetry.get_telemetry_data().values

    assert install(app) == ('/{value}',)

    async def exercise():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
            assert (await client.get('/42')).json() == {'value': 42}

    asyncio.run(exercise())


def test_wrapped_handlers_are_preserved(monkeypatch):
    from fastapi.routing import APIRoute

    app = FastAPI()

    @app.get('/')
    async def root():
        return {'ok': True}

    original = APIRoute.handle

    async def wrapped(self, scope, receive, send):
        await PlainTextResponse('restricted', status_code=403)(scope, receive, send)

    monkeypatch.setattr(APIRoute, 'handle', wrapped)
    assert install(app) == ()
    monkeypatch.setattr(APIRoute, 'handle', original)
    assert install(app) == ('/',)
    monkeypatch.setattr(APIRoute, 'handle', wrapped)

    async def exercise():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as client:
            assert (await client.get('/')).status_code == 403

    asyncio.run(exercise())
