"""``GET /system/health``: the platform, part by part."""

from typing import Dict, List, Optional

from reflowfy.contracts._base import Answer, Timestamp, one_of
from reflowfy.store.states import HealthStatus, WorkerStatus


class PartitionLag(Answer):
    """The workers' consumer-group lag on one partition of the job topic."""

    partition: int
    lag: int


class HealthComponent(Answer):
    """One part: the manager, postgres, kafka (distributed mode) or the workers. Each adds
    its own numbers: postgres ``latency_ms`` / ``connections`` / ``max_connections``, kafka
    the lag, the workers their counts."""

    name: str
    status: str = one_of(HealthStatus.ALL, "ok, degraded or down")
    detail: Optional[str] = None
    # manager
    version: Optional[str] = None
    failed_components: Optional[List[str]] = None
    # postgres
    latency_ms: Optional[float] = None
    connections: Optional[int] = None
    max_connections: Optional[int] = None
    # kafka
    topic: Optional[str] = None
    group_id: Optional[str] = None
    lag: Optional[int] = None
    partitions: Optional[List[PartitionLag]] = None
    # workers, in distributed mode
    online: Optional[int] = None
    busy: Optional[int] = None
    stale: Optional[int] = None
    unassigned_partitions: Optional[List[int]] = None


class WorkerRow(Answer):
    """A worker process's own row (``worker_processes``) with its status."""

    worker_id: str
    hostname: str
    pid: Optional[int] = None
    version: Optional[str] = None
    heartbeat_seconds: Optional[float] = None
    started_at: Timestamp
    heartbeat_at: Timestamp
    stopped_at: Timestamp = None
    partitions: List[int]
    current_job_id: Optional[str] = None
    current_execution_id: Optional[str] = None
    job_outcomes: Dict[str, int]
    status: str = one_of(WorkerStatus.ALL, "online, stale or stopped")


class SystemHealth(Answer):
    """The whole report; ``status`` is the worst part's."""

    status: str = one_of(HealthStatus.ALL, "The worst part's status")
    checked_at: str
    # The manager's EXECUTION_MODE as set: anything but "distributed" runs jobs in the manager.
    mode: str
    # Parts in order: manager, postgres, kafka (distributed mode), workers.
    components: List[HealthComponent]
    workers: List[WorkerRow]
