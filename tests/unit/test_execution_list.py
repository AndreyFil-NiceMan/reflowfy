"""What only Postgres is told by the list of runs (the other unit tests' database is SQLite)."""

from datetime import datetime

import pytest
from sqlalchemy.dialects import postgresql

from reflowfy.contracts.run_list import RunOrder, RunPosition
from reflowfy.reflow_manager.execution_list import after, in_order, sort_value


def _sql(clause) -> str:
    return str(clause.compile(dialect=postgresql.dialect()))


@pytest.mark.parametrize("sort", ["created_at", "pipeline", "jobs", "records_out", "duration"])
@pytest.mark.parametrize("descending", [True, False])
def test_runs_with_one_value_go_by_the_bytes_of_their_id(sort, descending):
    """ClickHouse orders ids by their bytes. In the database's own collation ("_" and capitals
    elsewhere) runs were on two pages of the merged list, or on none."""
    order = RunOrder(sort, descending)
    value = sort_value(order, datetime(2026, 12, 20))
    assert 'execution_id COLLATE "C"' in _sql(in_order(value, order)[1])
    assert 'execution_id COLLATE "C"' in _sql(after(value, RunPosition(1, "e1"), order))
    assert ('pipeline_name COLLATE "C"' in _sql(value)) == (sort == "pipeline")


def test_a_run_lasts_whole_milliseconds_and_until_now_at_most():
    sql = _sql(sort_value(RunOrder("duration"), datetime(2026, 12, 20)))
    assert sql.count("floor(extract(epoch FROM") == 2
    assert "CASE WHEN (executions.started_at <= " in sql
    assert "CASE WHEN (executions.completed_at < " in sql


def test_the_time_a_run_lay_ended_before_a_retry_is_not_part_of_its_duration():
    sql = _sql(sort_value(RunOrder("duration"), datetime(2026, 12, 20)))
    assert "- coalesce(executions.idle_ms, " in sql
