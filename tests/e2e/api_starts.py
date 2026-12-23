"""The API's startup as it logged it to Elasticsearch, read by both e2e suites."""

import time
from datetime import datetime
from typing import List

import httpx


def startup_events(es_url: str, since: datetime, timeout: float = 40) -> List[str]:
    """The ``event.action`` of every line the API logged since ``since``, once the line its
    startup ends with (``routes_ready``) is there and a later look finds no new one."""
    query = {
        "bool": {
            "filter": [
                {"match": {"service.name": "api"}},
                {"range": {"@timestamp": {"gte": since.isoformat()}}},
            ]
        }
    }
    deadline = time.monotonic() + timeout
    seen: List[str] = []
    while True:
        httpx.post(f"{es_url}/reflowfy-logs-*/_refresh", timeout=10).raise_for_status()
        found = httpx.post(
            f"{es_url}/reflowfy-logs-*/_search", json={"query": query, "size": 500}, timeout=10
        )
        found.raise_for_status()
        hits = [hit["_source"] for hit in found.json()["hits"]["hits"]]
        actions = [_action(source) for source in hits]
        if "routes_ready" in actions and len(actions) == len(seen):
            return actions
        assert time.monotonic() < deadline, f"no complete startup in the logs: {actions}"
        seen = actions
        time.sleep(1)


def _action(source: dict) -> str:  # ECS, dotted or nested
    return str(source.get("event.action") or (source.get("event") or {}).get("action") or "")
