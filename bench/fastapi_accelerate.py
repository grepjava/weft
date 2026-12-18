"""Compare FastAPI handlers over HTTP/1.1 with one Weft worker.

Run python -m bench.fastapi_accelerate with test dependencies installed.
Add --workload for query parameters, dependencies and response models.
Use --query to isolate the native parser on two accelerated routes.
Four load processes each keep 64 connections open, one request in flight per
connection. Where possible, pin the server and load to separate CPUs.
"""

import argparse
import asyncio
import multiprocessing
import os
import statistics
import time
from urllib.parse import urlsplit

from bench.apps.tb_asgi import app as raw
from bench.apps.tb_fastapi import app
from tests.conftest import serve_thread
from weft.contrib.fastapi import accelerate


ROUTES = [('GET /', b''), ('GET /user/123', b'123'), ('POST /user', b'')]
CLIENTS = 4
SECONDS = 2


QUERY_CASES = [
    ('GET /json/validate?q=2', b'{"q":2,"name":"x","items":[{"i":0},{"i":1}]}'),
    ('GET /dep?limit=5&offset=10', b'{"user":"Bearer token","limit":5,"offset":10}'),
]


def workload():
    from bench.apps.fastapi_app import _user, app

    users = [_user(i).model_dump_json().encode() for i in range(1, 51)]
    return app, [
        *QUERY_CASES,
        ('GET /users/42', users[41]),
        ('GET /users?n=50', b'[' + b','.join(users) + b']'),
    ]


def query_targets():
    from unittest.mock import patch

    from fastapi import FastAPI

    from bench.apps.fastapi_app import validate, with_dependencies
    from weft.contrib import _fastapi

    def build(parser):
        api = FastAPI()
        api.get('/json/validate')(validate)
        api.get('/dep')(with_dependencies)
        # The adapter binds the parser at setup. Neither app is patched
        # while serving requests.
        with patch.object(_fastapi, '_simple_query', parser):
            return accelerate(api)

    return [('Starlette parser', build(None)), ('Native parser', build(_fastapi._simple_query))]


def init_client(barrier, cases, headers):
    global ready, routes, extra_headers
    ready = barrier
    routes = cases
    extra_headers = headers


async def load(port):
    sockets = await asyncio.gather(*(asyncio.open_connection('127.0.0.1', port) for _ in range(64)))
    counts = []
    try:
        for route, body in routes:
            request = f'{route} HTTP/1.1\r\nHost: localhost\r\n{extra_headers}Content-Length: 0\r\n\r\n'.encode()
            length = b'\r\ncontent-length: ' + str(len(body)).encode() + b'\r\n'
            samples = []
            for seconds in (1, SECONDS, SECONDS, SECONDS):
                ready.wait(timeout=30)
                end = time.monotonic() + seconds
                tasks = [drive(reader, writer, request, body, length, end) for reader, writer in sockets]
                samples.append(sum(await asyncio.gather(*tasks)))
            counts.append(samples[1:])  # discard warmup
    finally:
        for _, writer in sockets:
            writer.close()
    return counts


async def drive(reader, writer, request, body, length, end):
    count = 0
    while time.monotonic() < end:
        writer.write(request)
        head = await reader.readuntil(b'\r\n\r\n')
        if not head.startswith(b'HTTP/1.1 200 ') or length not in head.lower():
            raise RuntimeError(head)
        if await reader.readexactly(len(body)) != body:
            raise RuntimeError('unexpected response body')
        count += time.monotonic() < end
    return count


def client(port, cpu):
    if cpu is not None:
        os.sched_setaffinity(0, {cpu})
    return asyncio.run(asyncio.wait_for(load(port), timeout=90))


def main():
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--workload', action='store_true', help='compare validation, dependency and model routes')
    mode.add_argument('--query', action='store_true', help='compare Starlette and native scalar query parsing')
    args = parser.parse_args()
    if args.workload or args.query:
        if args.query:
            cases = QUERY_CASES
            targets = query_targets()
        else:
            api, cases = workload()
            targets = [('FastAPI', api), ('Accelerated', api)]
        headers = 'Authorization: Bearer token\r\n'
    else:
        cases = ROUTES
        targets = [('Raw ASGI', raw), ('FastAPI', app), ('Accelerated', app)]
        headers = ''
    cpus = sorted(os.sched_getaffinity(0)) if hasattr(os, 'sched_getaffinity') else []
    pins = [None] * CLIENTS
    ctx = multiprocessing.get_context('spawn')
    with ctx.Pool(CLIENTS, initializer=init_client, initargs=(ctx.Barrier(CLIENTS), cases, headers)) as pool:
        if len(cpus) >= 2 * CLIENTS + 1:
            os.sched_setaffinity(0, {cpus[0]})
            pins = cpus[2 : 2 * CLIENTS + 1 : 2]
        for name, target in targets:
            if name == 'Accelerated':
                accelerate(target)
            with serve_thread(target) as url:
                port = urlsplit(url).port
                results = pool.starmap(client, [(port, cpu) for cpu in pins])
            for (route, _), counts in zip(cases, zip(*results, strict=True), strict=True):
                rates = [sum(sample) / SECONDS for sample in zip(*counts, strict=True)]
                print(name, route, round(statistics.median(rates)), 'req/s', flush=True)


if __name__ == '__main__':
    main()
