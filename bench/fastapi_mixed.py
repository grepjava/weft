"""Run python -m bench.fastapi_mixed to compare a mixed HTTP/1.1 workload.

One Weft worker, 32 persistent connections, a separate load process, CORS
middleware and four equally frequent routes on an included router. SQLite
reads run on one executor thread by default. Use --postgres with asyncpg and
WEFT_BENCH_PG_DSN to measure a pool of persistent PostgreSQL connections.
Each connection uses a private temporary table with the same 1,000 rows.
Use --json to keep acceleration enabled on both runs and vary only the
plain JSON response encoder.
"""

import argparse
import asyncio
import math
import multiprocessing
import os
import sqlite3
import statistics
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, closing
from importlib.util import find_spec
from unittest.mock import patch
from urllib.parse import urlsplit

from fastapi import APIRouter, FastAPI
from fastapi.middleware.cors import CORSMiddleware

from bench.apps.fastapi_app import User, _user, get_user, root, with_dependencies
from tests.conftest import serve_thread
from weft.contrib.fastapi import accelerate, acceleration_report


LOOKUP = '/lookup/42'
CASES = (
    ('/', b'{"hello":"world"}'),
    ('/dep?limit=5&offset=10', b'{"user":"Bearer token","limit":5,"offset":10}'),
    ('/users/42', _user(42).model_dump_json().encode()),
    (LOOKUP, b'{"id":42,"name":"user42"}'),
)
ORIGIN = 'https://example.com'


@asynccontextmanager
async def sqlite_lookup():
    with closing(sqlite3.connect(':memory:', check_same_thread=False)) as db, ThreadPoolExecutor(1) as executor:
        db.execute('CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)')
        db.executemany('INSERT INTO users VALUES (?, ?)', ((i, f'user{i}') for i in range(1000)))
        db.commit()

        def select(uid):
            return db.execute('SELECT name FROM users WHERE id = ?', (uid,)).fetchone()[0]

        async def lookup(uid):
            return await asyncio.get_running_loop().run_in_executor(executor, select, uid)

        yield lookup


@asynccontextmanager
async def postgres_lookup(dsn, pool_size, timings):
    import asyncpg

    async def seed(conn):
        await conn.execute("""
            CREATE TEMP TABLE weft_users (id integer PRIMARY KEY, name text);
            INSERT INTO pg_temp.weft_users SELECT i, 'user' || i FROM generate_series(0, 999) AS i;
            ANALYZE pg_temp.weft_users;
        """)

    async with asyncpg.create_pool(
        dsn, min_size=pool_size, max_size=pool_size, init=seed, timeout=10, command_timeout=10
    ) as pool:

        async def lookup(uid):
            start = time.perf_counter()
            async with pool.acquire() as conn:
                acquired = time.perf_counter()
                name = await conn.fetchval('SELECT name FROM pg_temp.weft_users WHERE id = $1', uid)
                fetched = time.perf_counter()
            # Returning the connection includes asyncpg's session reset.
            timings.append((acquired - start, fetched - acquired, time.perf_counter() - fetched))
            return name

        yield lookup


def build_app(dsn, pool_size, timings):
    lookup = None

    @asynccontextmanager
    async def lifespan(app):
        nonlocal lookup
        database = postgres_lookup(dsn, pool_size, timings) if dsn else sqlite_lookup()
        async with database as lookup:
            yield

    app = FastAPI(lifespan=lifespan)
    app.add_middleware(CORSMiddleware, allow_origins=[ORIGIN])
    router = APIRouter()
    router.get('/')(root)
    router.get('/dep')(with_dependencies)
    router.get('/users/{uid}', response_model=User)(get_user)

    @router.get('/lookup/{uid}')
    async def read_user(uid: int):
        name = await lookup(uid)
        return {'id': uid, 'name': name}

    app.include_router(router, prefix='/api')
    return app


async def run_load(port, seconds):
    cases = [
        (
            f'GET /api{path} HTTP/1.1\r\nHost: localhost\r\nOrigin: {ORIGIN}\r\nAuthorization: Bearer token\r\n\r\n'.encode(),
            body,
            path == LOOKUP,
        )
        for path, body in CASES
    ]
    cors = f'access-control-allow-origin: {ORIGIN}\r\n'.encode()
    latencies = []
    lookups = []

    async def drive(reader, writer, offset):
        errors = 0
        while time.perf_counter() < deadline:
            request, expected, is_lookup = cases[offset % len(cases)]
            offset += 1
            start = time.perf_counter()
            writer.write(request)
            head = (await reader.readuntil(b'\r\n\r\n')).lower()
            length = int(head.split(b'\r\ncontent-length: ')[1].split(b'\r\n')[0])
            body = await reader.readexactly(length)
            latency = time.perf_counter() - start
            latencies.append(latency)
            if is_lookup:
                lookups.append(latency)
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
    return len(latencies), elapsed, p99, sum(errors), len(lookups), statistics.fmean(lookups)


def client(port, seconds, cpu):
    if cpu is not None:
        os.sched_setaffinity(0, {cpu})
    return asyncio.run(asyncio.wait_for(run_load(port, seconds), timeout=seconds + 15))


def benchmark(load, load_cpu, enabled, dsn, pool_size, compare_json):
    timings = []
    app = build_app(dsn, pool_size, timings)
    if compare_json and not enabled:
        from weft.contrib import _fastapi

        with patch.object(_fastapi, '_simple_json', None):
            accelerate(app)
    elif enabled:
        accelerate(app)
    routes = acceleration_report(app)['routes']
    expected = 'accelerated' if enabled or compare_json else 'eligible'
    if len(routes) != len(CASES) or any(r['status'] != expected for r in routes):
        raise RuntimeError(f'This FastAPI version cannot accelerate all benchmark routes: {routes}')
    samples = []
    with serve_thread(app, lifespan='on') as url:
        port = urlsplit(url).port
        for seconds in (1, 2, 2, 2):
            # Every connection drains its final response before the client returns.
            timings.clear()
            start = time.process_time()
            count, wall, p99, errors, reads, lookup = load.apply(client, (port, seconds, load_cpu))
            cpu = time.process_time() - start
            if errors:
                raise RuntimeError(f'{errors} incorrect responses in {count} requests')
            sample = [count / wall, cpu * 1e6 / count, p99 * 1000, lookup * 1000]
            if dsn:
                if len(timings) != reads:
                    raise RuntimeError(f'Captured {len(timings)} database timings for {reads} lookups')
                sample.extend(statistics.fmean(column) * 1000 for column in zip(*timings, strict=True))
            samples.append(sample)
    rate, cpu_us, p99_ms, lookup_ms, *db = map(statistics.median, zip(*samples[1:], strict=True))
    name = 'Accelerated' if enabled else 'FastAPI'
    if compare_json:
        name = 'Native JSON' if enabled else 'Previous JSON'
    print(f'{name} {rate:.0f} req/s, {cpu_us:.1f} us CPU/req, p99 {p99_ms:.2f} ms, 0 errors', flush=True)
    if db:
        acquire, query, release = db
        print(
            f'  Mean lookup HTTP {lookup_ms:.3f} ms, pool acquire {acquire:.3f} ms, '
            f'query {query:.3f} ms, release {release:.3f} ms',
            flush=True,
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--postgres', action='store_true', help='use WEFT_BENCH_PG_DSN instead of in-memory SQLite')
    parser.add_argument('--pool-size', type=int, help='number of PostgreSQL connections (default 8)')
    parser.add_argument('--json', action='store_true', help='compare accelerated plain JSON response encoders')
    args = parser.parse_args()
    dsn = None
    if args.postgres:
        dsn = os.environ.get('WEFT_BENCH_PG_DSN')
        if not dsn:
            parser.error('--postgres requires WEFT_BENCH_PG_DSN')
        if args.pool_size is not None and args.pool_size < 1:
            parser.error('--pool-size must be positive')
        if find_spec('asyncpg') is None:
            parser.error('--postgres requires asyncpg')
        print(f'PostgreSQL pool size {args.pool_size or 8}', flush=True)
    elif args.pool_size is not None:
        parser.error('--pool-size requires --postgres')
    else:
        print('SQLite in memory', flush=True)

    cpus = sorted(os.sched_getaffinity(0)) if hasattr(os, 'sched_getaffinity') else []
    load_cpu = cpus[2] if len(cpus) >= 3 else None
    with multiprocessing.get_context('spawn').Pool(1) as load:
        if len(cpus) >= 3:
            os.sched_setaffinity(0, {cpus[0]})
        for enabled in (False, True):
            benchmark(load, load_cpu, enabled, dsn, args.pool_size or 8, args.json)


if __name__ == '__main__':
    main()
