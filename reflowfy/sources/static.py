"""In-memory static source.

Wraps a pre-computed list of records as a :class:`BaseSource`, so a pipeline
that already has its data (e.g. a :class:`~reflowfy.core.push_pipeline.PushPipeline`,
whose pushed records are its jobs' records) can skip the fetch step and feed
those records straight into the transformation/destination chain.

The planner builds it for a job whose source is a plain list; it is not a
user-facing connector.
"""

from typing import Any, Dict, Iterator, List, Optional

from reflowfy.sources.base import BaseSource


class StaticSource(BaseSource):
    """A source backed by an in-memory list of records.

    It plans one job holding all the records, so one resolution (e.g. one ID
    batch) maps to one job.
    """

    def __init__(self, records: List[Any]):
        """
        Initialize the static source.

        Args:
            records: The records this source serves. Used verbatim — values are
                not wrapped or transformed.
        """
        super().__init__(config={"records": list(records)})

    def __repr__(self) -> str:
        # The count, not the records: reflowfy test prints the source of every job, and a
        # pushed list printed whole (and its values) on that line.
        return f"StaticSource({len(self.config['records'])} records)"

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> List[Any]:
        """Return the in-memory records (honoring ``limit`` if given)."""
        records: List[Any] = self.config["records"]
        if limit is not None:
            return records[:limit]
        return records

    def split(self, runtime_params: Dict[str, Any]) -> Iterator["StaticSource"]:
        """A static source is already one job — its records are in config.

        Yields nothing when there are no records, so an empty result set does
        not produce a no-op job (consistent with the other sources' split()).
        """
        if not self.config["records"]:
            return
        yield self

    def health_check(self) -> bool:
        """An in-memory source is always healthy."""
        return True
