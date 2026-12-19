"""Measure request and response header handling over HTTP/1.1.

Run python -m bench.asgi_headers. One Weft worker and 256 persistent
connections use the same load driver as bench.fastapi_accelerate.
"""

import os

from bench.fastapi_accelerate import Case, compare


EXTRA = (
    'Accept: application/json\r\n'
    'Accept-Encoding: gzip, deflate, br\r\n'
    'Accept-Language: en-US,en;q=0.9\r\n'
    'User-Agent: ExampleClient/1.0\r\n'
    'Connection: keep-alive\r\n'
    'Content-Type: application/json\r\n'
    'Authorization: Bearer example\r\n'
    'Cookie: theme=light\r\n'
    'X-Request-ID: request-1\r\n'
    'X-Tag: first\r\n'
    'X-Tag: second\r\n'
    'Origin: https://example.com\r\n'
)
SHORT = [(b'content-length', b'2')]
LONG = [
    *SHORT,
    (b'content-type', b'application/json'),
    (b'cache-control', b'private, max-age=60'),
    (b'vary', b'accept-encoding'),
    (b'x-content-type-options', b'nosniff'),
    (b'access-control-allow-origin', b'https://example.com'),
    (b'x-frame-options', b'DENY'),
    (b'content-language', b'en'),
    (b'x-request-id', b'request-1'),
    (b'set-cookie', b'theme=light'),
    (b'set-cookie', b'language=en'),
    (b'via', b'1.1 proxy'),
]


async def app(scope, receive, send):
    if scope['type'] != 'http':
        return
    headers = SHORT if scope['path'] == '/short' else LONG
    body = str(len(scope['headers'])).zfill(2).encode()
    await send({'type': 'http.response.start', 'status': 200, 'headers': headers})
    await send({'type': 'http.response.body', 'body': body})


if __name__ == '__main__':
    cpus = os.sched_getaffinity(0) if hasattr(os, 'sched_getaffinity') else None
    for extra in ('', EXTRA):
        if cpus:
            os.sched_setaffinity(0, cpus)
        count = 2 + extra.count('\r\n')
        expected = f'{count:02d}'.encode()
        compare([(f'{count} request headers', app)], [Case('GET /short', expected), Case('GET /long', expected)], extra)
