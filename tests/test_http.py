import socket
import time
from urllib.parse import urlparse

import httpx
import pytest


def raw(url: str, data: bytes, *, read_until_close: bool = True, timeout: float = 5.0) -> bytes:
    u = urlparse(url)
    with socket.create_connection((u.hostname, u.port), timeout=timeout) as s:
        s.sendall(data)
        chunks = []
        while True:
            try:
                b = s.recv(65536)
            except TimeoutError:
                break
            if not b:
                break
            chunks.append(b)
            if not read_until_close:
                break
        return b''.join(chunks)


def test_hello(basic):
    r = httpx.get(basic + '/')
    assert r.status_code == 200
    assert r.text == 'Hello, world!'
    assert r.headers['content-length'] == '13'
    assert r.headers['content-type'] == 'text/plain'
    assert r.headers['server'] == 'weft'
    assert r.headers['date'].endswith(' GMT')


def test_scope(basic):
    r = httpx.get(basic + '/scope?a=1&b=%20x', headers={'X-Custom': 'Yes'})
    s = r.json()
    assert s['type'] == 'http'
    assert s['asgi'] == {'version': '3.0', 'spec_version': '2.4'}
    assert s['http_version'] == '1.1'
    assert s['method'] == 'GET'
    assert s['scheme'] == 'http'
    assert s['path'] == '/scope'
    assert s['raw_path'] == '/scope'
    assert s['query_string'] == 'a=1&b=%20x'
    assert s['root_path'] == ''
    assert s['client'][0] == '127.0.0.1'
    assert s['server'] == ['127.0.0.1', int(basic.rsplit(':', 1)[1])]
    assert ['x-custom', 'Yes'] in s['headers']
    assert s['state'] == {'started': True}


def test_request_scope_isolation():
    from tests.conftest import serve_thread

    seen = []

    async def app(scope, receive, send):
        headers = scope['headers']
        seen.append((scope['http_version'], scope['query_string'], headers.copy()))
        headers.clear()
        scope['http_version'] = 'changed'
        scope['query_string'] = b'changed'
        await send({'type': 'http.response.start', 'status': 204})
        await send({'type': 'http.response.body'})

    expected = []
    with serve_thread(app, lifespan='off') as url:
        for version, query, value in [('1.0', b'?p=a', b'one'), ('1.1', b'', b'two'), ('1.1', b'', b'one')]:
            headers = [
                (b'Host', b'example.org'),
                (b'Accept', value),
                (b'Accept', b'application/json'),
                (b'User-Agent', value * 100),
                (b'Cookie', b'id=' + value),
                (b'Authorization', b'Bearer ' + value),
                (b'X-' + b'A' * 128, value),
                (b'Connection', b'close'),
            ]
            request = b'GET /' + query + b' HTTP/' + version.encode() + b'\r\n'
            request += b''.join(name + b': ' + val + b'\r\n' for name, val in headers)
            assert b' 204 ' in raw(url, request + b'Proxy: hidden\r\nX_Test: hidden\r\n\r\n')
            expected.append((version, query[1:], [(name.lower(), val) for name, val in headers]))
    assert seen == expected


def test_path_decoding(basic):
    out = raw(basic, b'GET /sc%6Fpe/../%E2%9C%93?q HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n')
    assert out.startswith(b'HTTP/1.1 404')
    r = httpx.get(basic + '/scope/%E2%9C%93%20x')
    assert r.status_code == 404
    out = raw(basic, b'GET /%73cope HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n')
    assert b'"path": "/scope"' in out
    assert b'"raw_path": "/%73cope"' in out


def test_post_echo(basic):
    r = httpx.post(basic + '/echo', content=b'abc123')
    assert r.content == b'abc123'


def test_post_large(basic):
    body = bytes(range(256)) * 20_000  # ~5 MB
    r = httpx.post(basic + '/echo', content=body, timeout=30)
    assert r.content == body


def test_chunked_request(basic):
    def gen():
        for i in range(50):
            yield b'y' * (1000 + i)

    r = httpx.post(basic + '/size', content=gen())
    assert int(r.text) == sum(1000 + i for i in range(50))


def test_chunked_request_raw(basic):
    out = raw(basic, b'POST /echo HTTP/1.1\r\nhost: x\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n'
                     b'4\r\nWiki\r\n5;ext\r\npedia\r\n0\r\nx-trailer: 1\r\n\r\n')
    assert out.endswith(b'Wikipedia')


def test_streaming_response(basic):
    r = httpx.get(basic + '/stream?5')
    assert r.headers['transfer-encoding'] == 'chunked'
    assert r.text == ''.join(f'chunk{i}\n' for i in range(5))


def test_http10_close_delimited(basic):
    out = raw(basic, b'GET /stream HTTP/1.0\r\n\r\n')
    head, body = out.split(b'\r\n\r\n', 1)
    assert b'transfer-encoding' not in head
    assert b'connection: close' in head
    assert body == b'chunk0\nchunk1\nchunk2\n'


def test_http10_keep_alive(basic):
    out = raw(basic, b'GET / HTTP/1.0\r\nconnection: keep-alive\r\n\r\n', read_until_close=False)
    assert b'connection: keep-alive' in out
    assert out.endswith(b'Hello, world!')


def test_big_response(basic):
    with httpx.stream('GET', basic + '/big?20000000', timeout=30) as r:
        total = sum(len(c) for c in r.iter_bytes())
    assert total == 20_000_000


def test_keep_alive_reuse(basic):
    with httpx.Client() as c:
        for _ in range(20):
            assert c.get(basic + '/').text == 'Hello, world!'
        assert c.post(basic + '/echo', content=b'z' * 10).content == b'z' * 10


def test_pipelining(basic):
    req = b'GET / HTTP/1.1\r\nhost: x\r\n\r\n'
    out = raw(basic, req * 3 + b'GET / HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n')
    assert out.count(b'HTTP/1.1 200 OK') == 4
    assert out.count(b'Hello, world!') == 4


def test_head(basic):
    out = raw(basic, b'HEAD / HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n')
    assert out.startswith(b'HTTP/1.1 200 OK')
    assert out.endswith(b'\r\n\r\n')


def test_no_content(basic):
    r = httpx.get(basic + '/nocontent')
    assert r.status_code == 204
    assert r.content == b''
    assert 'content-length' not in r.headers
    assert 'transfer-encoding' not in r.headers


def test_app_headers(basic):
    r = httpx.get(basic + '/headers')
    assert r.headers['x-one'] == '1'
    assert r.headers['x-two'] == '2'
    assert r.headers.get_list('server') == ['custom']


def test_response_header_iterables():
    from tests.conftest import serve_thread

    pairs = [(b'set-cookie', b'a=1'), [bytearray(b'set-cookie'), memoryview(b'b=2')]]

    class Headers(list):
        def __iter__(self):
            return iter(pairs)

    async def app(scope, receive, send):
        headers = {'/list': pairs, '/tuple': tuple(pairs), '/iter': iter(pairs), '/subclass': Headers()}
        await send({'type': 'http.response.start', 'status': 200, 'headers': headers[scope['path']]})
        await send({'type': 'http.response.body'})

    with serve_thread(app, lifespan='off') as url, httpx.Client(base_url=url) as client:
        for path in ('/list', '/tuple', '/iter', '/subclass'):
            assert client.get(path).headers.get_list('set-cookie') == ['a=1', 'b=2']


def test_response_header_list_mutation():
    from tests.conftest import serve_thread

    async def app(scope, receive, send):
        class Pair:
            def __len__(self):
                return 2

            def __getitem__(self, index):
                if index == 0:
                    headers[:] = [(b'x-skipped', b'0'), (b'x-added', b'2')]
                return (b'x-first', b'1')[index]

        headers = [Pair()]
        await send({'type': 'http.response.start', 'status': 200, 'headers': headers})
        await send({'type': 'http.response.body'})

    with serve_thread(app, lifespan='off') as url:
        result = httpx.get(url).headers
    assert result['x-first'] == '1'
    assert result['x-added'] == '2'
    assert 'x-skipped' not in result


@pytest.mark.parametrize('pair', [(b'bad name', b'x'), (b'x', b'a\r\nb'), (b'content-length', b'invalid')])
def test_response_header_validation(pair):
    from tests.conftest import serve_thread

    async def app(scope, receive, send):
        with pytest.raises(ValueError):
            await send({'type': 'http.response.start', 'status': 200, 'headers': [pair]})
        await send({'type': 'http.response.start', 'status': 204})
        await send({'type': 'http.response.body'})

    with serve_thread(app, lifespan='off') as url:
        assert httpx.get(url).status_code == 204


def test_app_error(basic):
    r = httpx.get(basic + '/error')
    assert r.status_code == 500
    assert httpx.get(basic + '/').status_code == 200


def test_no_response(basic):
    assert httpx.get(basic + '/noresponse').status_code == 500


def test_bad_send(basic):
    assert httpx.get(basic + '/bad-send').status_code == 500


def test_died_halfway(basic):
    with pytest.raises(httpx.RemoteProtocolError):
        httpx.get(basic + '/halfway')
    assert httpx.get(basic + '/').status_code == 200


def test_expect_continue(basic):
    u = urlparse(basic)
    with socket.create_connection((u.hostname, u.port), timeout=5) as s:
        s.sendall(b'POST /echo HTTP/1.1\r\nhost: x\r\ncontent-length: 5\r\nexpect: 100-continue\r\n\r\n')
        assert s.recv(1024) == b'HTTP/1.1 100 Continue\r\n\r\n'
        s.sendall(b'hello')
        out = b''
        while not out.endswith(b'hello'):
            out += s.recv(1024)
        assert out.startswith(b'HTTP/1.1 200 OK')


def test_bad_request(basic):
    assert raw(basic, b'NOT A REQUEST\r\n\r\n').startswith(b'HTTP/1.1 400')
    assert raw(basic, b'GET / HTTP/1.1\r\ncontent-length: 1\r\ntransfer-encoding: chunked\r\n\r\n').startswith(
        b'HTTP/1.1 400')


def test_head_too_large(basic):
    out = raw(basic, b'GET / HTTP/1.1\r\nx-big: ' + b'a' * 70_000 + b'\r\n\r\n')
    assert out.startswith(b'HTTP/1.1 431')


def test_disconnect_delivered(basic):
    u = urlparse(basic)
    before = int(httpx.get(basic + '/disconnects').text)
    with socket.create_connection((u.hostname, u.port)) as s:
        s.sendall(b'GET /wait-disconnect HTTP/1.1\r\nhost: x\r\n\r\n')
        time.sleep(0.1)
    for _ in range(50):
        if int(httpx.get(basic + '/disconnects').text) == before + 1:
            break
        time.sleep(0.05)
    assert int(httpx.get(basic + '/disconnects').text) == before + 1


def test_outgoing_socket_on_same_loop(basic):
    r = httpx.get(basic + '/proxy')
    assert r.text == 'Hello, world!'


def test_to_thread(basic):
    assert httpx.get(basic + '/thread').text == 'threaded'


def test_asyncio_sleep(basic):
    t = time.perf_counter()
    assert httpx.get(basic + '/sleep?0.2').text == 'slept'
    assert 0.19 < time.perf_counter() - t < 1.0


def test_concurrency(basic):
    import concurrent.futures

    def one(i):
        with httpx.Client() as c:
            return [c.get(basic + '/sleep?0.05').text for _ in range(5)]

    with concurrent.futures.ThreadPoolExecutor(32) as ex:
        results = list(ex.map(one, range(32)))
    assert all(r == ['slept'] * 5 for r in results)


def test_app_errors_reported_once_and_task_semantics_kept(caplog):
    import asyncio
    import logging

    import httpx

    from tests.conftest import serve_thread

    async def app(scope, receive, send):
        if scope['type'] != 'http':
            return
        assert asyncio.current_task() is not None
        if scope['path'] == '/before':
            raise ValueError('boom-before')
        await send({'type': 'http.response.start', 'status': 200, 'headers': []})
        await send({'type': 'http.response.body', 'body': b'ok'})
        if scope['path'] == '/after':
            raise ValueError('boom-after')

    caplog.set_level(logging.DEBUG)
    with serve_thread(app, lifespan='off') as url:
        with httpx.Client() as c:
            assert c.get(url + '/before').status_code == 500
            assert c.get(url + '/after').text == 'ok'
            assert c.get(url + '/fine').text == 'ok'  # same connection still usable
    text = caplog.text
    assert text.count('boom-before') >= 1 and text.count('boom-after') >= 1
    reports = [r for r in caplog.records if r.exc_info and 'boom' in str(r.exc_info[1])]
    assert len(reports) == 2, [r.getMessage() for r in reports]
    assert 'never retrieved' not in text


def test_large_fixed_body_and_keep_alive():
    from tests.conftest import serve_thread

    chunk = bytes(range(256)) * 4096

    async def app(scope, receive, send):
        if scope['type'] != 'http':
            return
        if scope['path'] == '/small':
            await send({'type': 'http.response.start', 'status': 200})
            await send({'type': 'http.response.body', 'body': b'ok'})
            return
        headers = [(b'content-length', str(4 * len(chunk) + 1).encode()), (b'x-large', b'yes')]
        await send({'type': 'http.response.start', 'status': 200, 'headers': headers})
        await send({'type': 'http.response.body', 'body': b'!', 'more_body': True})
        for i in range(4):
            await send({'type': 'http.response.body', 'body': chunk, 'more_body': i < 3})

    with serve_thread(app) as url:
        # A slow reader forces the server to queue the unsent suffix. The
        # pipelined response must start exactly after the last payload byte.
        with socket.create_connection(('127.0.0.1', urlparse(url).port), timeout=5) as sock:
            sock.sendall(
                b'GET / HTTP/1.1\r\nHost: x\r\n\r\n'
                b'GET /small HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n'
            )
            time.sleep(0.05)
            with sock.makefile('rb') as reader:
                first, _, rest = reader.read().partition(b'\r\n\r\n')
            assert b'x-large: yes' in first
            assert rest.startswith(b'!' + chunk * 4 + b'HTTP/1.1 200 ')
            second = rest[4 * len(chunk) + 1 :]
            assert b'x-large:' not in second
            assert second.endswith(b'\r\n\r\nok')


def test_large_body_respects_framing():
    from tests.conftest import serve_thread

    body = b'abc' + b'x' * 65536

    async def app(scope, receive, send):
        if scope['type'] != 'http':
            return
        await send({'type': 'http.response.start', 'status': 200, 'headers': [(b'content-length', b'3')]})
        await send({'type': 'http.response.body', 'body': body})

    with serve_thread(app) as url:
        for method, expected in [(b'GET', b'abc'), (b'HEAD', b'')]:
            response = raw(url, method + b' / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n')
            assert response.split(b'\r\n\r\n', 1)[1] == expected
