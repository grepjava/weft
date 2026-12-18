"""Compare indexed routing with the framework's ordered scan."""

import httpx
import pytest
from fastapi import FastAPI, Request
from starlette.applications import Starlette
from starlette.convertors import Convertor
from starlette.responses import JSONResponse, PlainTextResponse
from starlette.routing import CONVERTOR_TYPES, Mount, Route

from tests.conftest import serve_thread
from weft.contrib.fastapi import accelerate, index_routes


@pytest.mark.parametrize('framework', [Starlette, FastAPI])
def test_dynamic_precedence_and_fallbacks(framework):
    app = framework()

    def add(path, name, method='GET'):
        async def endpoint(request: Request):
            assert request.scope['router'] is app.router
            return JSONResponse([name, request.path_params])

        if framework is FastAPI:
            app.add_api_route(path, endpoint, methods=[method])
        else:
            app.router.routes.append(Route(path, endpoint, methods=[method]))

    add('/orgs/public/items/new', 'first literal')
    add('/orgs/{org}/items/{item:int}', 'integer')
    add('/orgs/{org}/items/42', 'shadowed by integer')
    add('/orgs/{org}/items/{item}', 'string')
    add('/orgs/public/items/edit', 'shadowed by string')
    add('/orgs/public/items/edit', 'post', 'POST')
    add('/orgs/{org}/items/{item}', 'delete', 'DELETE')
    add('/{first}/profile', 'variable first')
    add('/users/{name}', 'variable second')
    add('/assets/{rest:path}/download', 'many segments')
    add('/assets/js/app/download', 'shadowed by path')
    add('/files/{name}.{ext}', 'partial segment')
    add('/{name}', 'wildcard')
    add('/later', 'shadowed by wildcard')
    cases = [
        ('GET', '/orgs/public/items/new'),
        ('GET', '/orgs/acme/items/042'),
        ('GET', '/orgs/acme/items/42'),
        ('GET', '/orgs/public/items/edit'),
        ('POST', '/orgs/public/items/edit'),
        ('DELETE', '/orgs/public/items/42'),
        ('PUT', '/orgs/acme/items/42'),
        ('HEAD', '/orgs/acme/items/42'),
        ('GET', '/orgs/acme/items/42/'),
        ('GET', '/orgs/acme/items/42%0A'),
        ('GET', '/users/profile'),
        ('GET', '/users/other'),
        ('GET', '/assets/js/app/download'),
        ('GET', '/files/caf%C3%A9.txt'),
        ('GET', '/later'),
        ('GET', '/missing/path/'),
    ]

    def exercise():
        with serve_thread(app, root_path='/api') as url, httpx.Client(base_url=url) as client:
            results = []
            for method, path in cases:
                response = client.request(method, path)
                redirect = response.headers.get('location', '').removeprefix(url)
                results.append((response.status_code, response.content, response.headers.get('allow'), redirect))
            return results

    expected = exercise()
    assert {200, 307, 404, 405} <= {row[0] for row in expected}
    index_routes(app)
    assert exercise() == expected


def test_index_skips_unrelated_routes_and_preserves_fastapi_validation(monkeypatch):
    app = FastAPI()

    async def get_item(org: str, item: int):
        return [org, item]

    for i in range(100):
        app.get(f'/orgs/{{org}}/resource-{i}/{{item}}')(get_item)
    accelerate(app)
    index_routes(app)
    matches = []
    original = Route.matches

    def track(self, scope):
        matches.append(self.path)
        return original(self, scope)

    monkeypatch.setattr(Route, 'matches', track)
    with serve_thread(app) as url, httpx.Client(base_url=url) as client:
        assert client.get('/orgs/acme/resource-99/042').json() == ['acme', 42]
        assert client.get('/orgs/acme/resource-99/bad').status_code == 422
    assert matches == ['/orgs/{org}/resource-99/{item}'] * 2


def test_custom_converter_runs_once_even_on_partial_match(monkeypatch):
    calls = []

    class Multi(Convertor):
        regex = '.+'

        def convert(self, value):
            calls.append(value)
            return value.upper()

    monkeypatch.setitem(CONVERTOR_TYPES, 'multi', Multi())

    async def read(request):
        return PlainTextResponse(request.path_params['rest'])

    async def write(request):
        return PlainTextResponse('written')

    app = Starlette(
        routes=[
            Route('/prefix/{rest:multi}/end', read),
            Route('/prefix/a/b/end', write, methods=['GET', 'POST']),
        ]
    )
    index_routes(app)
    with serve_thread(app) as url, httpx.Client(base_url=url) as client:
        assert client.get('/prefix/a/b/end').text == 'A/B'
        assert client.post('/prefix/a/b/end').text == 'written'
        assert client.delete('/prefix/a/b/end').status_code == 405
    assert calls == ['a/b'] * 3


def test_mount_and_custom_matchers_end_index():
    async def first(request):
        return PlainTextResponse('first')

    async def later(request):
        return PlainTextResponse('later')

    class Custom(Route):
        pass

    for boundary in (
        Custom('/sub/{value}', first),
        Mount('/sub', routes=[Route('/{value}', first)]),
    ):
        app = Starlette(routes=[Route('/early/{key}', later), boundary, Route('/sub/fixed', later)])
        index_routes(app)
        with serve_thread(app) as url:
            assert httpx.get(url + '/sub/fixed').text == 'first'
