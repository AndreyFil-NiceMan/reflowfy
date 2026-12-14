"""Distributed E2E: a pipeline written the way the docs' recipe teaches (the docs site's
``recipes`` page, which the agent skill bundles as ``docs/recipes.md``), over Kafka and real
workers (``pipelines/dist_agent_recipe_pipelines.py``, ``dist_agent_recipe``).
"""

from typing import Any, Callable, Dict, List

from .helpers import Manager, Sink, assert_exactly_once

Params = Callable[..., Dict[str, Any]]
PIPELINE = "dist_agent_recipe"
REGIONS = ["eu", "us", "br"]


def _expected(total: int) -> Dict[str, List[int]]:
    out: Dict[str, List[int]] = {r: [] for r in REGIONS}
    for i in range(1, total + 1):
        if i % 10:  # i % 10 == 0 has no email and is skipped
            out[REGIONS[i % 3]].append(i)
    return out


def test_custom_source_step_router_and_dedup_on_workers(
    manager: Manager, sink: Sink, channel: str, params: Params
):
    # The pattern the skill's bundled docs/recipes.md teaches: it must run on workers as written.
    channels = [f"{channel}-{r}" for r in REGIONS]
    try:
        first = manager.run(PIPELINE, params(pages=4, per_page=10))
        stats = manager.wait(first)
        assert stats["state"] == "completed", stats
        assert stats["total_jobs"] == 4  # one job per page, the secret resolved on a worker

        for region, ids in _expected(40).items():
            assert_exactly_once(sink, f"{channel}-{region}", ids)

        skips = 0
        for job in manager.jobs(first):
            skips += ((job["stats"] or {}).get("record_skip_reasons") or {}).get("missing email", 0)
        assert skips == 4

        # Same records again: dedup_key on the wrapped records writes nothing more.
        second = manager.run(PIPELINE, params(pages=4, per_page=10))
        assert manager.wait(second)["state"] == "completed"
        for region, ids in _expected(40).items():
            assert_exactly_once(sink, f"{channel}-{region}", ids)
    finally:
        for name in channels:
            sink.reset(name)
