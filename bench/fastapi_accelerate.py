"""Compare the three benchmarker routes over HTTP/1.1 with one Weft worker.

Run python -m bench.fastapi_accelerate with test dependencies installed.
Four load processes each keep 64 connections open, one request in flight per
connection. Where possible, pin the server and load to separate CPUs.
"""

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


def init_client(barrier):
    global ready
    ready = barrier


async def load(port):
    sockets = await asyncio.gather(*(asyncio.open_connection('127.0.0.1', port) for _ in range(64)))
    counts = []
    try:
        for route, body in ROUTES:
            request = f'{route} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n'.encode()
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
    cpus = sorted(os.sched_getaffinity(0)) if hasattr(os, 'sched_getaffinity') else []
    pins = [None] * CLIENTS
    ctx = multiprocessing.get_context('spawn')
    with ctx.Pool(CLIENTS, initializer=init_client, initargs=(ctx.Barrier(CLIENTS),)) as pool:
        if len(cpus) >= 2 * CLIENTS + 1:
            os.sched_setaffinity(0, {cpus[0]})
            pins = cpus[2 : 2 * CLIENTS + 1 : 2]
        for name, target in [('Raw ASGI', raw), ('FastAPI', app), ('Accelerated', app)]:
            if name == 'Accelerated':
                accelerate(target)
            with serve_thread(target) as url:
                port = urlsplit(url).port
                results = pool.starmap(client, [(port, cpu) for cpu in pins])
            for (route, _), counts in zip(ROUTES, zip(*results, strict=True), strict=True):
                rates = [sum(sample) / SECONDS for sample in zip(*counts, strict=True)]
                print(name, route, round(statistics.median(rates)), 'req/s', flush=True)


if __name__ == '__main__':
    main()
