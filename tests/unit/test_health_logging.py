"""A failed health probe says why, without the connection URL's password."""

import logging

from reflowfy.core.health import log_unhealthy
from reflowfy.sources.sql import SqlSource


def test_log_unhealthy_names_the_cause_and_masks_url_passwords(caplog):
    log = logging.getLogger("t.health")
    with caplog.at_level(logging.WARNING, logger="t.health"):
        result = log_unhealthy(
            log, "SQL source", ConnectionError("cannot reach postgresql://u:s3cret@db/x")
        )

    assert result is False
    (record,) = caplog.records
    assert "SQL source health check failed: ConnectionError" in record.getMessage()
    assert "s3cret" not in record.getMessage()
    assert record.event == "health_check_failed"  # type: ignore[attr-defined]


def test_an_unreachable_sql_source_logs_why(caplog, monkeypatch):
    monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)
    source = SqlSource(connection_url="sqlite:////nonexistent/dir/x.db", query="SELECT 1")

    with caplog.at_level(logging.WARNING):
        assert source.health_check() is False

    assert any(getattr(r, "event", None) == "health_check_failed" for r in caplog.records)


class TestHealthReasons:
    """The job's error carries what the failed probes saw (it used to say only
    "destination health check failed", the cause being in a warning line)."""

    def test_a_failed_probe_inside_the_scope_is_collected(self):
        from reflowfy.core.health import health_reasons, unhealthy_message

        with health_reasons() as reasons:
            log_unhealthy(
                logging.getLogger("t.health"),
                "Kafka destination",
                ConnectionError("Unable to bootstrap from kafka://u:pw@broker:9092"),
            )

        message = unhealthy_message(reasons)
        assert message.startswith("Destination health check failed: Kafka destination: ")
        assert "ConnectionError: Unable to bootstrap" in message
        assert "pw@" not in message

    def test_outside_a_scope_nothing_is_kept_and_the_message_is_the_old_one(self):
        from reflowfy.core.health import health_reasons, note_unhealthy, unhealthy_message

        note_unhealthy("nobody listens")
        with health_reasons() as reasons:
            pass
        assert reasons == []
        assert unhealthy_message(reasons) == "Destination health check failed"

    async def test_probes_in_tasks_of_their_own_report_to_the_scope(self):
        import asyncio

        from reflowfy.core.health import health_reasons, note_unhealthy

        async def probe(n: int) -> None:
            note_unhealthy(f"group {n}")
            note_unhealthy(f"group {n}")  # a reason is kept once

        with health_reasons() as reasons:
            await asyncio.gather(probe(1), probe(2))
        assert sorted(reasons) == ["group 1", "group 2"]
