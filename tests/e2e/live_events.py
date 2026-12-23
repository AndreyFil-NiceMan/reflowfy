"""Reads ``GET /events`` as the console does: server-sent events over an open answer."""

import json
import time
from typing import Any, Callable, Iterator, Tuple

import httpx

Event = Tuple[str, Any]


def events(answer: httpx.Response) -> Iterator[Event]:
    """Each event of an open stream (its name, its data); comments are passed over."""
    name = ""
    for line in answer.iter_lines():
        if line.startswith("event: "):
            name = line[len("event: ") :]
        elif line.startswith("data: "):
            yield name, json.loads(line[len("data: ") :])


def follow(told: Iterator[Event], until: Callable[[Event], bool], within: float = 60) -> Event:
    """The next of ``told`` (:func:`events`) that ``until`` says yes to. The stream is never silent for long (a comment
    every 10 s), so the deadline is looked at in time."""
    deadline = time.monotonic() + within
    for event in told:
        if until(event):
            return event
        assert time.monotonic() < deadline, f"not told within {within} s; last: {event}"
    raise AssertionError("the stream ended first")
