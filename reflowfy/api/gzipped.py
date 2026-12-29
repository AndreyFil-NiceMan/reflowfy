"""Which answers of the API go out gzipped: those of the routes made with :class:`GzippedRoute`.

A page of executions is 165 KB of JSON and a seventh of that gzipped, and a cluster often has no
proxy in front that would compress it. The app and each router ask for it by name, but for that of
``/events``, whose answer has no end: a middleware on the whole app would hold it back.

Beside text others choose, a compressed answer's length can tell a secret in it (BREACH). These
answers hold none of the caller's: the API token is only ever a header, which no other site can
make a browser send, and the credentials of a stored row are redacted before it leaves.
"""

import asyncio
import gzip
import re
from typing import Any, Callable, Coroutine, Dict

from fastapi import Request, Response
from fastapi.routing import APIRoute
from starlette.datastructures import Headers

#: A smaller answer fits in a few packets: compressing it saves nobody any time.
WORTH_GZIP_BYTES = 4096
#: The quickest level. The slowest takes many times as long, for an answer a quarter smaller.
LEVEL = 1

_REFUSED = re.compile(r"\s*q\s*=\s*0(\.0*)?\s*", re.IGNORECASE)


def takes_gzip(request: Headers) -> bool:
    """Whether the ``Accept-Encoding`` sent names gzip (or ``*``) and does not refuse it (q=0)."""
    takes: Dict[str, bool] = {}
    for item in ",".join(request.getlist("accept-encoding")).split(","):
        coding, _, weight = item.partition(";")
        takes[coding.strip().lower()] = not _REFUSED.fullmatch(weight)
    return takes.get("gzip", takes.get("*", False))


class GzippedRoute(APIRoute):
    """A route whose JSON answers go out gzipped to a caller that takes it. For answers that are
    whole when the route returns, not for a stream."""

    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        answer = super().get_route_handler()

        async def gzipped(request: Request) -> Response:
            response = await answer(request)
            if response.headers.get("content-type", "").startswith("application/json"):
                # On the plain and the small ones too: a cache must not mix the two up.
                response.headers.add_vary_header("Accept-Encoding")
                if len(response.body) >= WORTH_GZIP_BYTES and takes_gzip(request.headers):
                    # In a thread: /events and every other answer wait on the event loop.
                    response.body = await asyncio.to_thread(gzip.compress, response.body, LEVEL)
                    response.headers["Content-Encoding"] = "gzip"
                    response.headers["Content-Length"] = str(len(response.body))
            return response

        return gzipped
