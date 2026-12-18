"""Run python -m bench.fastapi_mixed to compare a mixed HTTP/1.1 workload.

One Weft worker, 32 persistent connections, a separate load process, CORS
middleware and four equally frequent routes on an included router. SQLite
reads run on one executor thread. The database fits in memory, so this is
a local query workload with no network round trip or cold disk reads.
"""

import asyncio
import math
import multiprocessing
import os
import sqlite3
import statistics
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from urllib.parse import urlsplit

from fastapi import APIRouter, FastAPI
from fastapi.middleware.cors import CORSMiddleware

from bench.apps.fastapi_app import User, _user, get_user, root, with_dependencies
from tests.conftest import serve_thread
from weft.contrib.fastapi import accelerate


CASES = (
    ('/', b'{"hello":"world"}'),
    ('/dep?limit=5&offset=10', b'{"user":"Bearer token","limit":5,"offset":10}'),
    ('/users/42', _user(42).model_dump_json().encode()),
    ('/lookup/42', b'{"id":42,"name":"user42"}'),
)
ORIGIN = 'https://example.com'


def build_app(db, executor):
    app = FastAPI()
    app.add_middleware(CORSMiddleware, allow_origins=[ORIGIN])
    router = APIRouter()
    router.get('/')(root)
    router.get('/dep')(with_dependencies)
    router.get('/users/{uid}', response_model=User)(get_user)

    def lookup(uid):
        return db.execute('SELECT name FROM users WHERE id = ?', (uid,)).fetchone()[0]

    @router.get('/lookup/{uid}')
    async def read_user(uid: int):
        name = await asyncio.get_running_loop().run_in_executor(executor, lookup, uid)
        return {'id': uid, 'name': name}

    app.include_router(router, prefix='/api')
    return app


async def run_load(port, seconds):
    cases = [
        (
            f'GET /api{path} HTTP/1.1\r\nHost: localhost\r\nOrigin: {ORIGIN}\r\nAuthorization: Bearer token\r\n\r\n'.encode(),
            body,
        )
        for path, body in CASES
    ]
    cors = f'access-control-allow-origin: {ORIGIN}\r\n'.encode()
    latencies = []

    async def drive(reader, writer, offset):
        errors = 0
        while time.perf_counter() < deadline:
            request, expected = cases[offset % len(cases)]
            offset += 1
            start = time.perf_counter()
            writer.write(request)
            head = (await reader.readuntil(b'\r\n\r\n')).lower()
            length = int(head.split(b'\r\ncontent-length: ')[1].split(b'\r\n')[0])
            body = await reader.readexactly(length)
            latencies.append(time.perf_counter() - start)
            if not head.startswith(b'http/1.1 200 ') or cors not in head or body != expected:
                errors += 1
        return errors

    sockets = await asyncio.gather(*(asyncio.open_connection('127.0.0.1', port) for _ in range(32)))
    try:
        start = time.perf_counter()
        deadline = start + seconds
        errors = await asyncio.gather(*(drive(r, w, i) for i, (r, w) in enumerate(sockets)))
        elapsed = time.perf_counter() - start
    finally:
        for _, writer in sockets:
            writer.close()
    latencies.sort()
    p99 = latencies[math.ceil(len(latencies) * 0.99) - 1]
    return len(latencies), elapsed, p99, sum(errors)


def client(port, seconds, cpu):
    if cpu is not None:
        os.sched_setaffinity(0, {cpu})
    return asyncio.run(asyncio.wait_for(run_load(port, seconds), timeout=seconds + 15))


def main():
    cpus = sorted(os.sched_getaffinity(0)) if hasattr(os, 'sched_getaffinity') else []
    load_cpu = cpus[2] if len(cpus) >= 3 else None
    with multiprocessing.get_context('spawn').Pool(1) as load:
        if len(cpus) >= 3:
            os.sched_setaffinity(0, {cpus[0]})
        with closing(sqlite3.connect(':memory:', check_same_thread=False)) as db, ThreadPoolExecutor(1) as executor:
            db.execute('CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)')
            db.executemany('INSERT INTO users VALUES (?, ?)', ((i, f'user{i}') for i in range(1000)))
            db.commit()
            for enabled in (False, True):
                app = build_app(db, executor)
                if enabled:
                    accelerate(app)
                with serve_thread(app) as url:
                    port = urlsplit(url).port
                    samples = []
                    for seconds in (1, 2, 2, 2):
                        start = time.process_time()
                        count, wall, p99, errors = load.apply(client, (port, seconds, load_cpu))
                        cpu = time.process_time() - start
                        if errors:
                            raise RuntimeError(f'{errors} incorrect responses in {count} requests')
                        samples.append((count / wall, cpu * 1e6 / count, p99 * 1000))
                rate, cpu_us, p99_ms = map(statistics.median, zip(*samples[1:], strict=True))
                name = 'Accelerated' if enabled else 'FastAPI'
                print(f'{name} {rate:.0f} req/s, {cpu_us:.1f} us CPU/req, p99 {p99_ms:.2f} ms, 0 errors', flush=True)


if __name__ == '__main__':
    main()
