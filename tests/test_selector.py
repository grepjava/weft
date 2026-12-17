"""Application socket readiness on the Tokio-backed asyncio selector."""

import socket
from contextlib import ExitStack

from weft._weft import EVENT_READ, EVENT_WRITE, Worker


def test_idle_readers_wake_and_rearm():
    with ExitStack() as stack:
        worker = Worker()
        stack.callback(worker.close)
        pairs = []
        for _ in range(64):
            reader, writer = socket.socketpair()
            stack.enter_context(reader)
            stack.enter_context(writer)
            reader.setblocking(False)
            worker.register(reader.fileno(), EVENT_READ)
            stack.callback(worker.unregister, reader.fileno())
            pairs.append((reader, writer))

        assert not worker.select(0)
        for i in (0, 31, 63, 31):
            reader, writer = pairs[i]
            expected = [(reader.fileno(), EVENT_READ)]
            writer.sendall(b'ab')
            assert list(worker.select(1)) == expected
            assert reader.recv(1) == b'a'
            # No new edge: unread bytes must still trigger the next poll.
            assert list(worker.select(0)) == expected
            assert reader.recv(1) == b'b'
            assert not worker.select(0)

        for _, writer in pairs:
            writer.sendall(b'x')
        ready = {}
        while len(ready) < len(pairs):
            events = worker.select(1)
            assert events
            for fd, mask in events:
                assert fd not in ready
                ready[fd] = mask
                worker.unregister(fd)
        assert ready == {reader.fileno(): EVENT_READ for reader, _ in pairs}


def test_change_interest_with_queued_readiness():
    worker = Worker()
    reader, writer = socket.socketpair()
    with reader, writer:
        reader.setblocking(False)
        fd = reader.fileno()
        try:
            worker.register(fd, EVENT_READ)
            assert not worker.select(0)
            worker.modify(fd, EVENT_READ | EVENT_WRITE)
            assert list(worker.select(1)) == [(fd, EVENT_WRITE)]
            worker.modify(fd, EVENT_READ)
            assert not worker.select(0)
            writer.sendall(b'x')
            assert list(worker.select(1)) == [(fd, EVENT_READ)]
            worker.unregister(fd)
            assert not worker.select(0)
            assert reader.recv(1) == b'x'
            worker.register(fd, EVENT_READ)
            assert not worker.select(0)
            writer.close()
            assert list(worker.select(1)) == [(fd, EVENT_READ)]
            assert reader.recv(1) == b''
        finally:
            worker.unregister(fd)
            worker.close()


def test_new_readiness_while_another_socket_stays_ready():
    worker = Worker()
    first, a = socket.socketpair()
    second, b = socket.socketpair()
    with first, a, second, b:
        try:
            for reader in (first, second):
                reader.setblocking(False)
                worker.register(reader.fileno(), EVENT_READ)
            a.sendall(b'a')
            assert list(worker.select(1)) == [(first.fileno(), EVENT_READ)]
            b.sendall(b'b')
            for _ in range(4):
                ready = dict(worker.select(0))
                if second.fileno() in ready:
                    break
            assert ready == {first.fileno(): EVENT_READ, second.fileno(): EVENT_READ}
        finally:
            worker.close()


def test_more_ready_sockets_than_one_tokio_task_budget():
    with ExitStack() as stack:
        sockets = []
        for _ in range(72):
            left, right = socket.socketpair()
            sockets.extend([stack.enter_context(left), stack.enter_context(right)])
        worker = Worker()
        stack.callback(worker.close)
        for sock in sockets:
            sock.setblocking(False)
            worker.register(sock.fileno(), EVENT_READ)
        for sock in sockets:
            sock.sendall(b'a')

        # Leave all sockets readable. Earlier entries must not keep later
        # ones from being observed even if the reactor delivers several batches.
        expected = {sock.fileno(): EVENT_READ for sock in sockets}
        for _ in range(32):
            ready = dict(worker.select(0.1))
            if ready == expected:
                break
        assert ready == expected
        assert dict(worker.select(0)) == expected
