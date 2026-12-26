"""Mock data source for testing without external dependencies."""

from typing import Any, Dict, Iterator, List, Mapping, Optional, Sequence
from reflowfy.core.types import Records, wrap_as_record
from reflowfy.sources.base import BaseSource, with_positive_ints


class MockSource(BaseSource):
    """
    Mock data source that generates fake data.

    Perfect for testing without external dependencies like Elasticsearch or databases.
    """

    def __init__(
        self,
        data: Sequence[Mapping[str, Any]],
        batch_size: int = 10,
    ):
        """
        Initialize mock source with sample data.

        Args:
            data: List of records to return
            batch_size: Records per batch for job splitting
        """
        config = {
            "data": data,
            "batch_size": batch_size,
        }
        super().__init__(with_positive_ints("mock_source", config, "batch_size"))

    def fetch(self, runtime_params: Any, limit: Optional[int] = None) -> Records:
        """
        Fetch data from mock source.

        Args:
            runtime_params: Runtime parameters (not used in mock)
            limit: Optional limit

        Returns:
            List of mock records
        """
        data = self.config["data"]

        if limit:
            data = data[:limit]

        return [wrap_as_record(item) for item in data]

    def split(self, runtime_params: Dict[str, Any]) -> Iterator["MockSource"]:
        """Slice the in-memory data into batch_size-sized MockSources."""
        data = self.config["data"]
        size = self.config["batch_size"]
        for i in range(0, len(data), size):
            yield MockSource._narrowed(self.config, data=data[i : i + size])

    def health_check(self) -> bool:
        """Mock source is always healthy."""
        return True


def mock_source(data: Sequence[Mapping[str, Any]], batch_size: int = 10) -> MockSource:
    """
    Factory function for mock source.

    Example:
        >>> source = mock_source([
        ...     {"id": 1, "name": "Alice", "age": 30},
        ...     {"id": 2, "name": "Bob", "age": 25},
        ... ])
    """
    return MockSource(data=data, batch_size=batch_size)


def generate_sample_data(count: int = 100) -> List[Dict[str, Any]]:
    """
    Generate sample data for testing.

    Args:
        count: Number of records to generate

    Returns:
        List of sample records
    """
    import random

    first_names = ["Alice", "Bob", "Charlie", "Diana", "Eve", "Frank", "Grace", "Henry"]
    last_names = ["Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller"]
    cities = ["New York", "Los Angeles", "Chicago", "Houston", "Phoenix", "Philadelphia"]

    data: List[Dict[str, Any]] = []
    for i in range(count):
        data.append(
            {
                "id": i + 1,
                "first_name": random.choice(first_names),
                "last_name": random.choice(last_names),
                "email": f"user{i+1}@example.com",
                "age": random.randint(18, 70),
                "city": random.choice(cities),
                "salary": random.randint(30000, 150000),
                "active": random.choice([True, False]),
            }
        )

    return data
