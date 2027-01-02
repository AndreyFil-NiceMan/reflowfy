"""A ``CLICKHOUSE_URL`` that reaches two ClickHouse servers with tables of their own, as a load
balancer over two shards does: the e2e stack's server and a second real one, which takes every
other new connection."""

import os
import socket
import subprocess
import threading
import time
import uuid
from contextlib import contextmanager
from typing import Container, Iterator, List, Tuple
from urllib.parse import urlsplit

import httpx

from tests.e2e.clickhouse_history import CLICKHOUSE_PASSWORD, CLICKHOUSE_URL
from tests.e2e.polling import POLL_INTERVAL

CLICKHOUSE_CONTAINER = os.getenv("E2E_CLICKHOUSE_CONTAINER", "reflofy-e2e-clickhouse")


class Balancer:
    """A TCP address that gives each new connection to the next of ``servers`` (URLs). It closes
    at once the connections whose numbers, counted from the last :meth:`restart`, are
    in ``refused``."""

    def __init__(self, servers: List[str]) -> None:
        self.servers = servers
        self.refused: Container[int] = ()
        self._seen = 0
        self._listening = socket.create_server(("127.0.0.1", 0))
        self.url = f"http://127.0.0.1:{self._listening.getsockname()[1]}"
        threading.Thread(target=self._accept, daemon=True).start()

    def restart(self, servers: List[str], refused: Container[int] = ()) -> None:
        self.servers, self.refused, self._seen = servers, refused, 0

    def close(self) -> None:
        self._listening.close()

    def _accept(self) -> None:
        while True:
            try:
                near, _ = self._listening.accept()
            except OSError:  # closed
                return
            number, self._seen = self._seen, self._seen + 1
            if number in self.refused:
                near.close()
                continue
            server = urlsplit(self.servers[number % len(self.servers)])
            far = socket.create_connection((server.hostname, server.port))
            for ends in ((near, far), (far, near)):
                threading.Thread(target=_pass_on, args=ends, daemon=True).start()


def _pass_on(here: socket.socket, there: socket.socket) -> None:
    try:
        while data := here.recv(65536):
            there.sendall(data)
    except OSError:
        pass
    for end in (here, there):
        try:
            end.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


@contextmanager
def second_clickhouse() -> Iterator[str]:
    """The URL of a ClickHouse of the stack's image and password, with nothing in it."""
    name = f"{CLICKHOUSE_CONTAINER}-second-{uuid.uuid4().hex[:8]}"

    def docker(*args: str) -> str:
        done = subprocess.run(["docker", *args], capture_output=True, text=True, check=True)
        return done.stdout.strip()

    image = docker("inspect", "--format", "{{.Config.Image}}", CLICKHOUSE_CONTAINER)
    password = f"CLICKHOUSE_PASSWORD={CLICKHOUSE_PASSWORD}"
    docker("run", "--detach", "--name", name, "-e", password, "-p", "127.0.0.1::8123", image)
    try:
        url = f"http://{docker('port', name, '8123/tcp').splitlines()[0]}"
        _wait_until_up(url)
        yield url
    finally:
        docker("rm", "--force", "--volumes", name)


def _wait_until_up(url: str) -> None:
    deadline = time.time() + 90
    while time.time() < deadline:
        try:
            if httpx.get(f"{url}/ping", timeout=5).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(POLL_INTERVAL)
    raise AssertionError(f"the second ClickHouse at {url} did not come up")


@contextmanager
def split_address() -> Iterator[Tuple[Balancer, List[str]]]:
    """A balancer over the stack's server and a second one, and the URLs of the two."""
    with second_clickhouse() as second:
        servers = [CLICKHOUSE_URL, second]
        balancer = Balancer(servers)
        try:
            yield balancer, servers
        finally:
            balancer.close()
