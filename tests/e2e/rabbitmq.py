"""The e2e stack's RabbitMQ, for the tests of ``rabbitmq_destination``."""

import asyncio
import json
import os
import time
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Dict, List, Optional, Set, Tuple

import aio_pika
from aio_pika.abc import AbstractChannel, AbstractIncomingMessage, AbstractQueue

HOST = os.getenv("E2E_RABBITMQ_HOST", "127.0.0.1")
PORT = int(os.getenv("E2E_RABBITMQ_PORT", "5673"))
URL = f"amqp://{HOST}:{PORT}/"
LOGIN: Dict[str, str] = {
    "username": os.getenv("E2E_RABBITMQ_USER", "reflowfy"),
    "password": os.getenv("E2E_RABBITMQ_PASSWORD", "e2e"),
}


@asynccontextmanager
async def open_channel() -> AsyncIterator[AbstractChannel]:
    connection = await aio_pika.connect(
        host=HOST, port=PORT, login=LOGIN["username"], password=LOGIN["password"]
    )
    async with connection:
        yield await connection.channel()


@asynccontextmanager
async def temporary_queue(
    name: str, arguments: Optional[Dict[str, Any]] = None
) -> AsyncIterator[Tuple[AbstractChannel, AbstractQueue]]:
    """A queue that is gone when the test ends."""
    async with open_channel() as channel:
        queue = await channel.declare_queue(name, arguments=arguments)
        try:
            yield channel, queue
        finally:
            await queue.delete(if_unused=False, if_empty=False)


async def drain(
    queue: AbstractQueue, expected: int, timeout: float = 60.0
) -> List[AbstractIncomingMessage]:
    """``expected`` messages, and any that still come within a second: duplicates."""
    found: List[AbstractIncomingMessage] = []
    deadline = time.monotonic() + timeout
    quiet = 0
    while time.monotonic() < deadline and quiet < 10:
        message = await queue.get(fail=False, no_ack=True)
        if message is not None:
            found.append(message)
            quiet = 0
            continue
        if len(found) >= expected:
            quiet += 1
        await asyncio.sleep(0.1)
    return found


def body(message: AbstractIncomingMessage) -> Any:
    return json.loads(message.body)


#: Confirm.SelectOk (class 85, method 11): the last answer before the first publish.
CONFIRMS_ON = b"\x00\x55\x00\x0b"


class Proxy:
    """TCP between a client and the broker, to lose or silence one test's connections."""

    def __init__(self) -> None:
        self.port = 0
        self.connections = 0
        self._writers: Set[asyncio.StreamWriter] = set()
        self._tasks: Set["asyncio.Task[None]"] = set()
        self._last_answer = b""
        self._answers = asyncio.Event()
        self._answers.set()

    @property
    def url(self) -> str:
        return f"amqp://127.0.0.1:{self.port}/"

    async def __aenter__(self) -> "Proxy":
        self._server = await asyncio.start_server(self._accept, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *_: Any) -> None:
        self._server.close()
        self.cut()
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    def cut(self) -> None:
        """Drop every connection open now."""
        for writer in self._writers:
            writer.close()
        self._writers.clear()

    def silence(self) -> None:
        """Hold back what the broker says, as one that is out of memory does."""
        self._answers.clear()

    def silence_after(self, answer: bytes) -> None:
        """Pass the broker's answers on up to the first one that holds ``answer``."""
        self._last_answer = answer

    def speak(self) -> None:
        self._last_answer = b""
        self._answers.set()

    async def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.connections += 1
        from_broker, to_broker = await asyncio.open_connection(HOST, PORT)
        self._writers |= {writer, to_broker}
        for source, target, held in ((reader, to_broker, False), (from_broker, writer, True)):
            task = asyncio.ensure_future(self._copy(source, target, held))
            self._tasks.add(task)

    async def _copy(
        self, source: asyncio.StreamReader, target: asyncio.StreamWriter, held: bool
    ) -> None:
        try:
            while data := await source.read(65536):
                if held:
                    await self._answers.wait()
                target.write(data)
                await target.drain()
                if held and self._last_answer and self._last_answer in data:
                    self.silence()
        except OSError:
            pass
        finally:
            target.close()
