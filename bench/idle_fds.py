"""Measure Weft with idle application sockets. Run with python -m bench.idle_fds.

Each socket pair simulates one idle asyncio reader, separate from the incoming
HTTP connection. The client issues one request at a time over keep-alive.
"""

import argparse
import asyncio
import contextlib
import socket
import statistics
import time
from urllib.parse import urlsplit

from bench.apps.asgi_min import app as raw
from bench.apps.tb_fastapi import app as api
from tests.conftest import serve_thread


@contextlib.asynccontextmanager
async def readers(count):
    loop = asyncio.get_running_loop()
    with contextlib.ExitStack() as stack:
        for _ in range(count):
            reader, peer = socket.socketpair()
            stack.enter_context(reader)
            stack.enter_context(peer)
            reader.setblocking(False)
            loop.add_reader(reader, reader.recv, 1)
            stack.callback(loop.remove_reader, reader)
        yield


def benchmark(count, seconds):
    async def app(scope, receive, send):
        if scope['type'] == 'lifespan':
            async with readers(count):
                await api(scope, receive, send)
        else:
            target = raw if scope['path'] == '/raw' else api
            await target(scope, receive, send)

    with serve_thread(app, lifespan='on') as url:
        addr = urlsplit(url)
        with socket.create_connection((addr.hostname, addr.port), timeout=30) as sock, sock.makefile('rb') as stream:
            for route in ['GET /raw', 'GET /', 'GET /user/123', 'POST /user']:
                request = (route + ' HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n').encode()
                expected = b'123' if route.endswith('123') else b''

                def once():
                    sock.sendall(request)
                    if not stream.readline().startswith(b'HTTP/1.1 200 '):
                        raise RuntimeError('unexpected status')
                    while (line := stream.readline()) != b'\r\n':
                        if not line:
                            raise EOFError
                    if stream.read(len(expected)) != expected:
                        raise RuntimeError('unexpected response')

                for _ in range(8):
                    once()
                rates = []
                for _ in range(5):
                    start = time.perf_counter()
                    n = 0
                    while time.perf_counter() - start < seconds or n < 8:
                        once()
                        n += 1
                    rates.append(n / (time.perf_counter() - start))
                print(count, route, round(statistics.median(rates), 1), 'req/s', flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('counts', nargs='*', type=int, default=[0, 1024, 4096])
    parser.add_argument('--seconds', type=float, default=0.2, help='minimum sample duration')
    args = parser.parse_args()
    for count in args.counts:
        benchmark(count, args.seconds)
