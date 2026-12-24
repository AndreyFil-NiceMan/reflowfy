"""Read what arrived on a queue of the e2e IBM MQ queue manager.

Over MQ's own REST API, so the tests see what another program gets, and the machine that
runs them needs no IBM client library. The queues are defined in ``ibm_mq.mqsc``.
"""

import json
import os
import re
import time
from typing import Any, Callable, Dict, List, NamedTuple, Optional

import httpx

from tests.e2e.polling import POLL_INTERVAL

IBM_MQ_REST_URL = os.getenv("E2E_IBM_MQ_REST_URL", "https://localhost:9444")
USER, PASSWORD = "app", "passw0rd"

# ibm-mq-usr: 'tenant;"t1";string,step;"load";string' (properties with a dot are left out)
_PROPERTY = re.compile(r'(\w+);"([^"]*)";string')


class Message(NamedTuple):
    body: Any
    properties: Dict[str, str]
    persistent: bool


class Queue:
    """One queue; reading a message takes it off."""

    def __init__(self, name: str) -> None:
        self._path = f"/ibmmq/rest/v3/messaging/qmgr/QM1/queue/{name}/message"
        self._http = httpx.Client(
            base_url=IBM_MQ_REST_URL,
            auth=(USER, PASSWORD),
            headers={"ibm-mq-rest-csrf-token": "e2e"},  # any value: MQ asks for the header
            verify=False,  # the image makes itself a certificate
            trust_env=False,
            timeout=30,
        )

    def close(self) -> None:
        self._http.close()

    def take(self) -> Optional[Message]:
        """The next message, or None when the queue is empty."""
        response = self._http.delete(self._path)
        if response.status_code == 204:
            return None
        assert response.status_code == 200, f"{response.status_code}: {response.text}"
        # Latin-1, as MQ writes it: httpx would read the bytes of a garbled "é" as UTF-8, right again.
        response.headers.encoding = "iso-8859-1"
        return Message(
            json.loads(response.text),
            dict(_PROPERTY.findall(response.headers.get("ibm-mq-usr", ""))),
            response.headers["ibm-mq-md-persistence"] == "persistent",
        )

    def take_all(self) -> List[Message]:
        messages: List[Message] = []
        while (message := self.take()) is not None:
            messages.append(message)
        return messages

    def take_until(self, done: Callable[[], bool], timeout: float = 90) -> List[Message]:
        """Every message that arrives until ``done()``, as a consumer beside the run would."""
        messages: List[Message] = []
        deadline = time.time() + timeout
        while time.time() < deadline:
            ended = done()  # asked first: what was sent before the end is still taken
            messages += self.take_all()
            if ended:
                return messages
            time.sleep(POLL_INTERVAL)
        raise AssertionError(f"not done after {timeout}s; {len(messages)} messages so far")
