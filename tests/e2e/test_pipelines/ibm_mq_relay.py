"""A TCP relay in front of the queue manager, so a test can break a connection on purpose.

``drop`` closes the connections, ``hold`` lets nothing through until ``release``. With
``hold_after`` it holds by itself once so many bytes have gone to the server.
"""

import contextlib
import socket
import threading
from typing import List, Optional


class Relay:
    def __init__(self, target: str, hold_after: Optional[int] = None) -> None:
        host, _, port = target.rstrip(")").partition("(")
        self._target = (host, int(port))
        self._hold_after = hold_after
        self._sent = 0
        self._sockets: List[socket.socket] = []
        self._flowing = threading.Event()
        self._flowing.set()
        self.held = threading.Event()
        self.stopped_a_job = False  # the pipeline's own note
        self._server = socket.create_server(("127.0.0.1", 0))
        self.conn_name = f"127.0.0.1({self._server.getsockname()[1]})"
        threading.Thread(target=self._accept, daemon=True).start()

    def hold(self) -> None:
        self._flowing.clear()
        self.held.set()

    def release(self) -> None:
        self._flowing.set()

    def drop(self) -> None:
        """Cut every connection; an error when there is none to cut."""
        if not self._sockets:
            raise AssertionError("no connection went through the relay")
        while self._sockets:
            self._cut(self._sockets.pop())

    def _accept(self) -> None:
        while True:
            client, _ = self._server.accept()
            server = socket.create_connection(self._target)
            self._sockets += [client, server]
            for source, sink in ((client, server), (server, client)):
                threading.Thread(target=self._pump, args=(source, sink), daemon=True).start()

    def _pump(self, source: socket.socket, sink: socket.socket) -> None:
        with contextlib.suppress(OSError):
            while data := source.recv(65536):
                if sink.getpeername()[1] == self._target[1]:
                    self._sent += len(data)
                    if self._hold_after is not None and self._sent > self._hold_after:
                        self._hold_after = None
                        self.hold()
                self._flowing.wait(60)
                sink.sendall(data)
        for end in (source, sink):
            self._cut(end)
            with contextlib.suppress(ValueError):  # the other direction ended first
                self._sockets.remove(end)

    @staticmethod
    def _cut(end: socket.socket) -> None:
        with contextlib.suppress(OSError):
            end.shutdown(socket.SHUT_RDWR)
