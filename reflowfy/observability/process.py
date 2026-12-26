"""How a service's process starts and ends its observability."""

import logging
import os

from reflowfy.observability.logging import setup_logging
from reflowfy.observability.tracing import flush_tracing, init_tracing


def start(service: str) -> None:
    """Set up ``service``'s logs, then its tracing: that logs its settings."""
    setup_logging(service_name=service)
    init_tracing(service_name=service)


def leave(code: int) -> None:
    """End the process at once, its spans and logs sent: a normal exit waits for every
    thread still busy, and refuses new ones meanwhile."""
    flush_tracing()
    logging.shutdown()
    os._exit(code)
