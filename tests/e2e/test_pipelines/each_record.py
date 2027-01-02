"""``each_record(api_destination(...))``: one request per record, for the test pipelines.

What a pipeline gets from a ``@destination(per_record=True)`` function that returns one
destination for every record. The distributed pipelines import it too: they are copied
beside this file (``scripts/e2e_dev.sh``).
"""

from typing import Any

from reflowfy import BaseDestination, RecordDestination, destination


@destination("each_record", per_record=True)
def _to_one(record: Any, runtime_params: Any, *, one: BaseDestination) -> BaseDestination:
    return one


def each_record(one: BaseDestination) -> RecordDestination:
    return _to_one(one=one)
