"""Run with python -m bench.route_index [number of routes] [--dynamic]."""

import argparse
import socket
import statistics
import time
from urllib.parse import urlsplit

from fastapi import FastAPI
from starlette.applications import Starlette
from starlette.responses import PlainTextResponse
from starlette.routing import Route

from tests.conftest import serve_thread
from weft.contrib.fastapi import accelerate, acceleration_report, index_routes


async def raw(scope, receive, send):
    if scope['type'] == 'http':
        await send({'type': 'http.response.start', 'status': 200})
        await send({'type': 'http.response.body', 'body': b'ok'})


async def endpoint(request):
    return PlainTextResponse('ok')


async def fast_endpoint():
    return PlainTextResponse('ok')


async def dynamic_endpoint(request):
    return PlainTextResponse(request.path_params['org'] + str(request.path_params['item_id']))


async def fast_dynamic_endpoint(org: str, item_id: int):
    return PlainTextResponse(org + str(item_id))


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


def enable_acceleration(api, n):
    rows = acceleration_report(accelerate(api))['routes']
    if len(rows) != n or any(row['status'] != 'accelerated' for row in rows):
        raise RuntimeError('FastAPI acceleration unavailable for the benchmark routes')


def dynamic(n, accelerated):
    from bench.fastapi_accelerate import Case, compare

    paths = [f'/orgs/{{org}}/items/{i}/{{item_id:int}}' for i in range(n)]
    starlette = Starlette(routes=[Route(path, dynamic_endpoint) for path in paths])
    api = FastAPI()
    for path in paths:
        api.get(path)(fast_dynamic_endpoint)
    if accelerated:
        enable_acceleration(api, n)

    def targets():
        for name, app in [('Starlette', starlette), ('Accelerated FastAPI' if accelerated else 'FastAPI', api)]:
            yield name, app
            yield f'Indexed {name}', index_routes(app)

    cases = [Case(f'GET /orgs/acme/items/{i}/042', b'acme42') for i in dict.fromkeys((0, n - 1))]
    compare(targets(), cases)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('n', type=int, nargs='?', default=5000)
    parser.add_argument('--dynamic', action='store_true', help='match a literal segment between two parameters')
    parser.add_argument('--accelerate', action='store_true', help='enable FastAPI acceleration for both measurements')
    args = parser.parse_args()
    n = args.n
    if n < 1:
        parser.error('number of routes must be positive')
    if args.dynamic:
        dynamic(n, args.accelerate)
        return
    print('Raw ASGI', round(measure(raw, '/foo', 32000)), 'req/s', flush=True)
    paths = [f'/items/{i}' for i in range(n)]
    starlette = Starlette(routes=[Route(path, endpoint) for path in paths])
    api = FastAPI()
    for path in paths:
        api.get(path)(fast_endpoint)
    if args.accelerate:
        enable_acceleration(api, n)
    for app in (starlette, api):
        baseline = measure(app, paths[-1], 160)
        print(type(app).__name__, round(baseline), 'req/s', flush=True)

        index_routes(app)
        indexed = measure(app, paths[-1], 3200)
        print('indexed', round(indexed), 'req/s', f'{indexed / baseline:.1f}x', flush=True)


if __name__ == '__main__':
    main()
