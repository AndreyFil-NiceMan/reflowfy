"""Run a service whose answers may stay open: the live event streams.

On SIGTERM uvicorn stops taking connections, then waits for every answer in progress before
the app's own shutdown runs. A stream has no end of its own, so one open console would hold
that wait until the pod is killed, and the manager would never hand its runs over.
:class:`StreamingServer` ends the open streams first; a stream is one the server can end when
it is sent through :func:`until_exit`.
"""

import asyncio
import sys
from types import FrameType
from typing import Any, AsyncGenerator, Callable, List, Optional, Set

import uvicorn

#: The exit code uvicorn itself uses for a server that could not start.
STARTUP_FAILURE = 3

# What ends each open stream. Called from the signal handler, so each only schedules.
_open_streams: Set[Callable[[], None]] = set()
# The server was told to exit. It goes on taking requests for a moment after that, so a
# stream may still be opened: it ends at once.
_exiting = False


async def until_exit(chunks: AsyncGenerator[bytes, None]) -> AsyncGenerator[bytes, None]:
    """``chunks``, until they end, the client leaves or the server is told to exit."""
    loop = asyncio.get_running_loop()
    exiting = asyncio.Event()

    def end() -> None:
        loop.call_soon_threadsafe(exiting.set)

    _open_streams.add(end)
    leave = asyncio.ensure_future(exiting.wait())
    following: Optional["asyncio.Future[bytes]"] = None
    try:
        while not _exiting:
            following = asyncio.ensure_future(chunks.__anext__())
            await asyncio.wait({following, leave}, return_when=asyncio.FIRST_COMPLETED)
            if not following.done():
                return
            try:
                chunk = following.result()
            except StopAsyncIteration:
                return
            yield chunk
    finally:
        _open_streams.discard(end)
        waiting: List["asyncio.Future[Any]"] = [leave, *([following] if following else [])]
        for task in waiting:
            task.cancel()
        # Cancelled first: a generator cannot be closed while it is running.
        await asyncio.gather(*waiting, return_exceptions=True)
        await chunks.aclose()


def end_streams() -> None:
    """End every stream sent through :func:`until_exit`, open now or opened from now on
    (safe in a signal handler)."""
    global _exiting
    _exiting = True
    for end in list(_open_streams):
        end()


class StreamingServer(uvicorn.Server):
    """A uvicorn server that ends the open streams when it is told to exit."""

    def handle_exit(self, sig: int, frame: Optional[FrameType]) -> None:
        end_streams()
        super().handle_exit(sig, frame)


def serve(app: Any, host: str, port: int) -> None:
    """``uvicorn.run`` for the API and the manager, on a :class:`StreamingServer`."""
    from reflowfy.observability.access_log import uvicorn_log_config

    # The access log hides credentials passed as query parameters (pipeline params).
    server = StreamingServer(
        uvicorn.Config(app, host=host, port=port, log_config=uvicorn_log_config())
    )
    try:
        server.run()
    except KeyboardInterrupt:
        pass  # Ctrl-C, raised again once the server has stopped
    if not server.started:
        sys.exit(STARTUP_FAILURE)
