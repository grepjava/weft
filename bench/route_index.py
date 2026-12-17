"""Run with python -m bench.route_index [number of literal routes]."""

import socket
import statistics
import sys
import time
from urllib.parse import urlsplit

from fastapi import FastAPI
from starlette.applications import Starlette
from starlette.responses import PlainTextResponse
from starlette.routing import Route

from tests.conftest import serve_thread
from weft.contrib.fastapi import index_routes


async def raw(scope, receive, send):
    if scope['type'] == 'http':
        await send({'type': 'http.response.start', 'status': 200})
        await send({'type': 'http.response.body', 'body': b'ok'})


async def endpoint(request):
    return PlainTextResponse('ok')


async def fast_endpoint():
    return PlainTextResponse('ok')


def measure(app, path, count):
    with serve_thread(app) as url:
        addr = urlsplit(url)
        with socket.create_connection((addr.hostname, addr.port), timeout=10) as sock:
            request = f'GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n'.encode()
            batch = request * 16
            reader = sock.makefile('rb')
            samples = []
            for _ in range(6):
                start = time.perf_counter()
                for _ in range(count // 16):
                    sock.sendall(batch)
                    for _ in range(16):
                        if not reader.readline().startswith(b'HTTP/1.1 200 '):
                            raise RuntimeError('unexpected status')
                        while line := reader.readline():
                            if line == b'\r\n':
                                break
                        if reader.read(2) != b'ok':
                            raise RuntimeError('unexpected body')
                samples.append(count / (time.perf_counter() - start))
            reader.close()
    return statistics.median(samples[1:])


def main(n):
    print('Raw ASGI', round(measure(raw, '/foo', 32000)), 'req/s', flush=True)
    paths = [f'/items/{i}' for i in range(n)]
    starlette = Starlette(routes=[Route(path, endpoint) for path in paths])
    api = FastAPI()
    for path in paths:
        api.get(path)(fast_endpoint)
    for app in (starlette, api):
        baseline = measure(app, paths[-1], 160)
        print(type(app).__name__, round(baseline), 'req/s', flush=True)

        index_routes(app)
        indexed = measure(app, paths[-1], 3200)
        print('indexed', round(indexed), 'req/s', f'{indexed / baseline:.1f}x', flush=True)


if __name__ == '__main__':
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 5000)
