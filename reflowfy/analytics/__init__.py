"""Execution history in ClickHouse (opt in: ``ANALYTICS_ENABLED``).

Postgres stays the live state and the source of truth; the manager copies finished
executions, jobs, their steps and child-run requests to a ClickHouse the operator runs
(``reflow_manager/analytics_sync.py``), so history outlives the Postgres purge.
This package holds what does not depend on a service: the settings, the client, the
tables (``reflowfy analytics init``) and the mapping from Postgres rows to history rows.
It imports only ``core``, ``store`` and ``observability``; ``clickhouse-connect`` (the ``clickhouse`` extra)
is imported only when a client is made.
"""
