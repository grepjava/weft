"""Compare FastAPI handlers over HTTP/1.1 with one Weft worker.

Run python -m bench.fastapi_accelerate with test dependencies installed.
Add --workload for query parameters, dependencies and response models.
Add --body for JSON POST requests with model validation.
Use --query to isolate the native parser on two accelerated routes.
Use --json to compare the previous and native JSON response encoders.
Use --dispatch alone or with --body or --workload to compare route indexing.
Four load processes each keep 64 connections open, one request in flight per
connection. Report median throughput and mean server CPU time per request.
Where possible, pin the server and load to separate CPUs.
"""

import argparse
import asyncio
import multiprocessing
import os
import statistics
import threading
import time
from typing import Annotated, NamedTuple
from urllib.parse import urlsplit

from bench.apps.tb_asgi import app as raw
from tests.conftest import serve_thread
from weft.contrib.fastapi import accelerate, acceleration_report, index_routes


class Case(NamedTuple):
    route: str
    expected: bytes
    payload: bytes = b''
    status: int = 200


ROUTES = [Case('GET /', b''), Case('GET /user/123', b'123'), Case('POST /user', b'')]
CLIENTS = 4
SECONDS = 2
SAMPLES = 3


QUERY_CASES = [
    Case('GET /json/validate?q=2', b'{"q":2,"name":"x","items":[{"i":0},{"i":1}]}'),
    Case('GET /dep?limit=5&offset=10', b'{"user":"Bearer token","limit":5,"offset":10}'),
]


def workload():
    from bench.apps.fastapi_app import _user, app

    users = [_user(i).model_dump_json().encode() for i in range(1, 51)]
    return app, [
        *QUERY_CASES,
        Case('GET /users/42', users[41]),
        Case('GET /users?n=50', b'[' + b','.join(users) + b']'),
    ]


def body_workload():
    from fastapi import Depends, FastAPI

    from bench.apps.fastapi_app import Item, User, _ctx, _user, create_item, create_user

    api = FastAPI()
    api.post('/items')(create_item)
    api.post('/users', response_model=User, status_code=201)(create_user)

    @api.post('/orders/{uid}')
    async def order(uid: int, item: Item, context: Annotated[dict, Depends(_ctx)]):
        return {'id': uid, 'item': item.name, **context}

    item = b'{"name":"a","price":1.5,"tags":["x","y"]}'
    user = _user(42).model_dump_json().encode()
    return api, [
        Case('POST /items', item, item),
        Case('POST /users', user, user, 201),
        Case(
            'POST /orders/42?limit=5&offset=10',
            b'{"id":42,"item":"a","user":"Bearer token","limit":5,"offset":10}',
            item,
        ),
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


def dispatch_workload():
    from fastapi import FastAPI

    from bench.apps.fastapi_app import root
    from bench.apps.tb_fastapi import create_user, get_user, index

    api = FastAPI()
    api.get('/')(index)
    api.get('/user/{id}')(get_user)
    api.post('/user')(create_user)
    api.get('/json')(root)
    return api, [*ROUTES, Case('GET /json', b'{"hello":"world"}')]


def json_workload():
    from unittest.mock import patch

    from fastapi import FastAPI
    from starlette.responses import JSONResponse

    from bench.apps.fastapi_app import _user, root
    from weft.contrib import _fastapi

    # Materialize the rows outside the timed region, as for a read from
    # an in-memory store. Both handlers must serialize the result per request.
    rows = [_user(i).model_dump() for i in range(1, 51)]

    async def users():
        return rows

    async def filtered():
        return {'items': [{'id': 1, '_sa_instance_state': 'hidden'}]}

    cases = [
        Case('GET /', b'{"hello":"world"}'),
        Case('GET /users', JSONResponse(rows).body),
        Case('GET /filtered', b'{"items":[{"id":1}]}'),
    ]

    def build(encoder):
        api = FastAPI()
        api.get('/')(root)
        api.get('/users')(users)
        api.get('/filtered')(filtered)
        with patch.object(_fastapi, '_simple_json', encoder):
            accelerate(api)
        routes = acceleration_report(api)['routes']
        if len(routes) != len(cases) or any(r['status'] != 'accelerated' for r in routes):
            raise RuntimeError(f'JSON routes were not accelerated: {routes}')
        return api

    return [('Previous', build(None)), ('Native', build(_fastapi._simple_json))], cases


def init_client(barrier, cases, headers):
    global ready, routes, extra_headers
    ready = barrier
    routes = cases
    extra_headers = headers


async def load(port):
    sockets = await asyncio.gather(*(asyncio.open_connection('127.0.0.1', port) for _ in range(64)))
    counts = []
    try:
        for route, body, payload, status in routes:
            headers = extra_headers + ('Content-Type: application/json\r\n' if payload else '')
            request = (
                f'{route} HTTP/1.1\r\nHost: localhost\r\n{headers}Content-Length: {len(payload)}\r\n\r\n'.encode()
                + payload
            )
            prefix = f'HTTP/1.1 {status} '.encode()
            length = b'\r\ncontent-length: ' + str(len(body)).encode() + b'\r\n'
            samples = []
            for sample in range(SAMPLES + 1):
                ready.wait(timeout=30)
                end = time.monotonic() + (SECONDS if sample else 1)
                tasks = [drive(reader, writer, request, prefix, body, length, end) for reader, writer in sockets]
                results = await asyncio.gather(*tasks)
                completed, total = zip(*results, strict=True)
                samples.append((sum(completed), sum(total)))
            ready.wait(timeout=30)
            counts.append(samples[1:])  # discard warmup
    finally:
        for _, writer in sockets:
            writer.close()
    return counts


async def drive(reader, writer, request, prefix, body, length, end):
    count = total = 0
    while time.monotonic() < end:
        writer.write(request)
        head = await reader.readuntil(b'\r\n\r\n')
        if not head.startswith(prefix) or length not in head.lower():
            raise RuntimeError(head)
        if await reader.readexactly(len(body)) != body:
            raise RuntimeError('unexpected response body')
        total += 1
        count += time.monotonic() < end
    return count, total


def client(port, cpu):
    try:
        if cpu is not None:
            os.sched_setaffinity(0, {cpu})
        return asyncio.run(asyncio.wait_for(load(port), timeout=90))
    except BaseException:
        ready.abort()
        raise


def measure(pool, barrier, port, pins, cases):
    pending = pool.starmap_async(client, [(port, cpu) for cpu in pins])
    cpu_times = []
    try:
        for _ in cases:
            barrier.wait(timeout=30)  # warmup
            barrier.wait(timeout=30)  # first timed sample
            start = time.process_time()
            for _ in range(SAMPLES):
                barrier.wait(timeout=30)
            cpu_times.append(time.process_time() - start)
    except threading.BrokenBarrierError:
        pending.get(timeout=30)  # surface client failures
        raise
    return pending.get(timeout=30), cpu_times


def compare(targets, cases, headers=''):
    """Measure each app before advancing the iterator to configure the next."""
    cpus = sorted(os.sched_getaffinity(0)) if hasattr(os, 'sched_getaffinity') else []
    pins = [None] * CLIENTS
    ctx = multiprocessing.get_context('spawn')
    barrier = ctx.Barrier(CLIENTS + 1)
    with ctx.Pool(CLIENTS, initializer=init_client, initargs=(barrier, cases, headers)) as pool:
        if len(cpus) >= 2 * CLIENTS + 1:
            os.sched_setaffinity(0, {cpus[0]})
            pins = cpus[2 : 2 * CLIENTS + 1 : 2]
        for name, target in targets:
            with serve_thread(target) as url:
                port = urlsplit(url).port
                results, cpu_times = measure(pool, barrier, port, pins, cases)
            for case, counts, cpu in zip(cases, zip(*results, strict=True), cpu_times, strict=True):
                rates = [sum(n for n, _ in sample) / SECONDS for sample in zip(*counts, strict=True)]
                # The server also processed the last in-flight responses that
                # clients drained just after the throughput deadline.
                total = sum(n for client_counts in counts for _, n in client_counts)
                rate = round(statistics.median(rates))
                print(f'{name} {case.route} {rate} req/s, {cpu * 1e6 / total:.2f} us CPU/req', flush=True)


def main():
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--workload', action='store_true', help='compare validation, dependency and model routes')
    mode.add_argument('--body', action='store_true', help='compare JSON body validation and model responses')
    mode.add_argument('--query', action='store_true', help='compare Starlette and native scalar query parsing')
    mode.add_argument('--json', action='store_true', help='compare accelerated plain JSON response encoders')
    parser.add_argument(
        '--dispatch', action='store_true', help='compare route indexing alone or with --body or --workload'
    )
    args = parser.parse_args()
    if args.dispatch and (args.query or args.json):
        parser.error('--dispatch cannot be combined with --query or --json')
    if args.json:
        compare(*json_workload())
        return
    headers = 'Authorization: Bearer token\r\n'
    if args.query:
        compare(query_targets(), QUERY_CASES, headers)
        return
    if args.workload or args.body:
        api, cases = body_workload() if args.body else workload()
    elif args.dispatch:
        api, cases = dispatch_workload()
        headers = ''
    else:
        from bench.apps.tb_fastapi import app

        api, cases, headers = app, ROUTES, ''

    def targets():
        if not args.dispatch:
            if not (args.workload or args.body):
                yield 'Raw ASGI', raw
            yield 'FastAPI', api
        accelerate(api)
        if args.body or (args.dispatch and not args.workload):
            rows = acceleration_report(api)['routes']
            if len(rows) != len(cases) or any(row['status'] != 'accelerated' for row in rows):
                raise RuntimeError(f'Routes were not accelerated: {rows}')
        yield 'Accelerated', api
        if args.dispatch:
            yield 'Accelerated + index', index_routes(api)

    compare(targets(), cases, headers)


if __name__ == '__main__':
    main()
