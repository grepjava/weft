"""Optional request acceleration, WebTransport and HTTP/3 for FastAPI and Starlette.

FastAPI is a Starlette application, and Starlette's router asserts that a scope
is `http`, `websocket` or `lifespan` before it looks at anything else. A
WebTransport session is none of those, so it has to be answered before the
framework sees it:

    from fastapi import FastAPI
    from weft.contrib.fastapi import WebTransportRouter

    api = FastAPI()
    app = WebTransportRouter(api)          # serve this one

    @app.route("/echo")
    async def echo(session):
        await session.accept()
        async for stream in session.incoming_streams():
            await stream.send(b"echo:" + await stream.read(), end=True)

Paths use Starlette's spelling: `{room}`, `{count:int}`, `{id:uuid}`.

Everything that is not a WebTransport session goes to `api` untouched, so the
rest of the application is unaffected -- including over HTTP/3, which needs no
integration at all because a request is the same request whatever carried it.
"""

import asyncio

from .asgi import (
    AltSvcMiddleware,
    WebTransportRouter as _BaseRouter,
    http_version,
    is_http3,
    session_from,
    supports_webtransport,
)


__all__ = [
    'AltSvcMiddleware',
    'WebTransportEndpoint',
    'WebTransportRouter',
    'accelerate',
    'acceleration_report',
    'http_version',
    'index_routes',
    'is_http3',
    'session_from',
    'supports_webtransport',
]


def accelerate(app):
    """Specialize simple async FastAPI routes in place and return the app.

    Call after registering routes, before serving. Keep route definitions
    fixed afterwards. Unsupported routes and FastAPI versions stay unchanged.
    """
    _, supported = _check_app(app, 'accelerate')
    if supported:
        from ._fastapi import specialize

        specialize(app)
    return app


def acceleration_report(app):
    """Describe installed, eligible and skipped FastAPI HTTP handlers without replacing them.

    This is a setup-time snapshot. Individual requests can still fall back to
    FastAPI, for example when telemetry or dependency overrides are active.
    Unsupported versions are reported without inspecting private route data.
    """
    version, supported = _check_app(app, 'acceleration_report')
    routes = []
    if supported:
        from ._fastapi import describe_routes

        routes = describe_routes(app)
    return {'fastapi_version': version, 'supported': supported, 'routes': routes}


def _check_app(app, operation):
    import fastapi

    if not isinstance(app, fastapi.FastAPI):
        raise TypeError(f'{operation} requires a FastAPI application')

    # The adapter depends on FastAPI's handler structure. Review new versions
    # before enabling it, without restricting what Weft itself can serve.
    version = fastapi.__version__.split('.')
    supported = (
        len(version) == 3
        and all(part.isdecimal() for part in version)
        and version[0] == '0'
        and 141 <= int(version[1]) <= 168
    )
    return fastapi.__version__, supported


class WebTransportEndpoint:
    """A class-based endpoint, in the shape of Starlette's WebSocketEndpoint.

        class Chat(WebTransportEndpoint):
            async def on_connect(self):
                await self.session.accept()

            async def on_stream(self, stream):
                await stream.send(b"echo:" + await stream.read(), end=True)

            async def on_datagram(self, data):
                await self.session.send_datagram(data)

        app.add_route("/chat", Chat)

    Streams and datagrams are handled concurrently, so a slow stream holds up
    neither the datagrams nor the streams behind it. Each `on_stream` runs in
    its own task, and an exception in one ends the session rather than being
    swallowed.
    """

    def __init__(self, session):
        self.session = session

    @property
    def scope(self):
        return self.session.scope

    @property
    def path_params(self):
        return self.session.path_params

    async def on_connect(self):
        """Called first. Accept the session here, or close it to refuse."""
        await self.session.accept()

    async def on_stream(self, stream):
        """Called once per stream the peer opens."""

    async def on_datagram(self, data):
        """Called once per datagram."""

    async def on_disconnect(self, code, reason):
        """Called once, after the session has ended."""

    async def dispatch(self):
        error = None
        try:
            await self.on_connect()
            if not self.session.accepted:
                return
            tasks = [
                asyncio.ensure_future(self._streams()),
                asyncio.ensure_future(self._datagrams()),
            ]
            try:
                done, pending = await asyncio.wait(set(tasks), return_when=asyncio.FIRST_EXCEPTION)
                for task in pending:
                    task.cancel()
                for task in done:
                    task.result()
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
        except BaseException as exc:
            error = exc
            raise
        finally:
            if self.session.accepted:
                try:
                    await self.on_disconnect(self.session.close_code, self.session.close_reason)
                except Exception:
                    if error is None:
                        raise

    async def _streams(self):
        """Runs one `on_stream` task per stream, and fails if any of them do.

        A handler that raises has to reach `dispatch()`, which is the only
        thing that can end the session -- and it has to reach it *when* it
        raises, not whenever the next stream happens to arrive, because on a
        session where no further stream ever arrives that is never. So the
        failure is recorded by the done callback into a future this waits on
        alongside the accept loop.
        """
        running = set()
        failed = asyncio.get_running_loop().create_future()

        def finished(task):
            running.discard(task)
            if task.cancelled() or failed.done():
                return
            error = task.exception()
            if error is not None:
                failed.set_exception(error)

        async def accept():
            async for stream in self.session.incoming_streams():
                task = asyncio.ensure_future(self.on_stream(stream))
                running.add(task)
                task.add_done_callback(finished)
            if running:
                await asyncio.gather(*running)

        accepting = asyncio.ensure_future(accept())
        try:
            await asyncio.wait({accepting, failed}, return_when=asyncio.FIRST_COMPLETED)
            # A handler's failure is the more informative of the two, and the
            # accept loop may have finished cleanly beside it.
            if failed.done():
                failed.result()
            if accepting.done():
                accepting.result()
        finally:
            accepting.cancel()
            for task in list(running):
                task.cancel()
            await asyncio.gather(accepting, *running, return_exceptions=True)
            if not failed.done():
                failed.cancel()
            elif not failed.cancelled():
                failed.exception()  # retrieved, so asyncio does not warn

    async def _datagrams(self):
        async for data in self.session.datagrams():
            await self.on_datagram(data)


class WebTransportRouter(_BaseRouter):
    """The generic router, plus registration of `WebTransportEndpoint`
    subclasses, which is how Starlette's own routes are usually written."""

    def add_route(self, path, handler):
        if isinstance(handler, type) and issubclass(handler, WebTransportEndpoint):
            endpoint = handler

            async def run(session):
                await endpoint(session).dispatch()

            super().add_route(path, run)
            return handler
        return super().add_route(path, handler)


class _RouteView:
    """Give the framework's own dispatcher a single candidate on a hit."""

    __slots__ = ('prepare', 'router', 'routes')

    def __init__(self, router, route, bind):
        self.router = router
        self.routes = (route,)
        self.prepare = bind(route) if bind else None

    def __getattr__(self, name):
        return getattr(self.router, name)


def _route_segments(route):
    """Find literal segments whose position is fixed for every matching URL."""
    from starlette.convertors import FloatConvertor, IntegerConvertor, StringConvertor, UUIDConvertor

    single = (StringConvertor, IntegerConvertor, FloatConvertor, UUIDConvertor)
    fixed_width = all(type(c) in single for c in route.param_convertors.values())
    choices = []
    for position, part in enumerate(route.path.split('/')):
        if '{' in part:
            # A path or custom converter may consume any number of slashes.
            # In that case only use the prefix before the first parameter.
            if not fixed_width:
                break
        elif part:
            choices.append((position, part))
    # Every HTTP route starts with '/'. Routes without a fixed segment
    # must compete with every other candidate, including literal paths.
    return choices or [(0, '')]


def _dynamic_lookup(entries):
    from collections import Counter
    from heapq import merge

    # Pick one selective key per route. For /orgs/{org}/orders/{id},
    # 'orders' usually eliminates many more candidates than 'orgs'.
    counts = Counter(key for _, _, choices in entries for key in choices)
    tables = {}
    for order, view, choices in entries:
        position, part = min(choices, key=counts.get)
        table = tables.setdefault(position, {})
        table.setdefault(part, []).append((order, view))
    limit = max(tables) + 1

    def lookup(path, method, literal):
        parts = path.split('/', limit)
        groups = []
        for position, table in tables.items():
            if position < len(parts):
                group = table.get(parts[position])
                if group:
                    groups.append(group)
        if groups:
            candidates = groups[0] if len(groups) == 1 else merge(*groups)
            for order, view in candidates:
                if literal and order > literal[0]:
                    break
                route = view.routes[0]
                # Keep the match, but leave conversion until the winning
                # method is known. FastAPI and Starlette resolve partials.
                match = route.path_regex.match(path)
                if match:
                    return (view, match) if method in route.methods else (None, None)
        return (literal[1], None) if literal else (None, None)

    return lookup


def index_routes(app):
    """Index a fixed prefix of standard HTTP routes on FastAPI or Starlette.

    Call once after registration, before serving. Keep routes and their methods
    fixed afterwards. Mounts and custom matchers end the indexed prefix.
    Misses and ambiguous method matches use normal routing.
    """
    from starlette.routing import Route, Router, get_route_path

    router = app.router
    allowed = (Route,)
    bind = None
    if type(router) is not Router:
        from fastapi import FastAPI
        from fastapi.routing import APIRoute, APIRouter

        if type(router) is not APIRouter:
            raise TypeError('index_routes requires a standard FastAPI or Starlette router')
        allowed = (Route, APIRoute)
        if isinstance(app, FastAPI) and _check_app(app, 'index_routes')[1]:
            from ._fastapi import indexed_dispatch

            bind = indexed_dispatch(router)

    original = router.middleware_stack
    if original != router.app:
        raise ValueError('index_routes requires an unwrapped router dispatcher')
    dispatch = type(router).app
    routes = router.routes
    size = len(routes)
    by_path = {}
    dynamic = []
    for order, route in enumerate(routes):
        if type(route) not in allowed or not route.methods or 'matches' in vars(route):
            break
        view = _RouteView(router, route, bind)
        if route.param_convertors:
            dynamic.append((order, view, _route_segments(route)))
            continue
        methods = by_path.setdefault(route.path, {})
        for method in route.methods:
            methods.setdefault(method, (order, view))

    if not by_path and not dynamic:
        return app
    lookup = _dynamic_lookup(dynamic) if dynamic else None
    first_dynamic = dynamic[0][0] if dynamic else size

    async def indexed(scope, receive, send):
        if scope['type'] == 'http' and router.routes is routes and len(routes) == size:
            path = get_route_path(scope)
            # A regex ending in $ also matches before a final newline.
            if not path.endswith('\n'):
                method = scope['method']
                methods = by_path.get(path)
                literal = methods.get(method) if methods else None
                if lookup and (not literal or literal[0] > first_dynamic):
                    view, match = lookup(path, method, literal)
                else:
                    view = literal[1] if literal else None
                    match = None
                if view is not None:
                    scope.setdefault('router', router)
                    route = view.routes[0]
                    if view.prepare and view.prepare(route, scope, match):
                        await route.handle(scope, receive, send)
                    else:
                        await dispatch(view, scope, receive, send)
                    return
        await original(scope, receive, send)

    router.middleware_stack = indexed
    return app
