"""Distributed E2E: transformations, start_pipeline checks and the worker's consumer, over
Kafka and real workers.

Per-record timeouts, sync per-record / batch / source step retries, ``validate_steps`` on
annotated steps, ``SkipRecord`` before ``SkipJob``, a broken per-record list, the
``start_pipeline`` calls the checks refuse, and Kafka messages on ``reflow.jobs`` that are
not jobs.

Pipelines: ``pipelines/dist_cov_c_pipelines.py``.
"""

import asyncio
import json
import os
import re
import time
import uuid
from typing import Any, Callable, Dict, List, Optional

import httpx
import pytest
from aiokafka import AIOKafkaProducer

from .helpers import Manager, Sink, assert_exactly_once

Params = Callable[..., Dict[str, Any]]

KAFKA_SERVERS = os.getenv("E2E_KAFKA_SERVERS", "127.0.0.1:9095")
JOBS_TOPIC = os.getenv("E2E_DIST_JOBS_TOPIC", "reflow.jobs")
# The first worker's metrics (scripts/e2e-distributed.override.yml).
WORKER_METRICS_URL = os.getenv("E2E_DIST_WORKER_METRICS_URL", "http://localhost:9102/metrics")


def ids(n: int) -> List[int]:
    return list(range(1, n + 1))


def _errors(manager: Manager, execution: str) -> List[str]:
    return [str(j.get("error_message") or "") for j in manager.jobs(execution)]


def _job_stats(manager: Manager, execution: str) -> List[Dict[str, Any]]:
    return [dict(j.get("stats") or {}) for j in manager.jobs(execution)]


class TestSteps:
    def test_timeouts_retries_and_validated_outputs(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        execution = manager.run("dist_cov_c_steps", params(total=20, per_job=10))

        stats = manager.wait(execution)
        assert (stats["state"], stats["jobs_completed"]) == ("completed", 2), stats
        # Ids 3 and 13 outlive the per-record timeout and are skipped.
        assert_exactly_once(sink, channel, [i for i in ids(20) if i not in (3, 13)])
        for job in _job_stats(manager, execution):
            assert job["record_skip_reasons"] == {"TimeoutError": 1}
            # Each slice's first fetch, each kept record's first call and each job's
            # first batch call failed once on its worker, and was retried.
            assert job["step_retries"] == {
                "source:DistCovCSource": 1,
                "dist_cov_c_sync_retry": 9,
                "dist_cov_c_batch_retry": 1,
            }

    def test_a_skip_before_a_drop_is_kept(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        execution = manager.run(
            "dist_cov_c_steps", params(total=10, per_job=5, scenario="skip_then_drop")
        )

        assert manager.wait(execution)["state"] == "completed"
        assert sink.ids(channel) == []
        for job in _job_stats(manager, execution):
            assert job["skip_reason"] == "enough of this job"
            assert job["record_skip_reasons"] == {"first of its job": 1}

    @pytest.mark.parametrize(
        "scenario, message",
        [
            ("bad_list", "returned list with str at position 1"),
            (
                "bad_output",
                "'dist_cov_c_checked' failed: returned record 1 of 5 does not match CovCRecord",
            ),
        ],
    )
    def test_a_step_that_breaks_its_contract_fails_the_job(
        self,
        manager: Manager,
        sink: Sink,
        channel: str,
        params: Params,
        scenario: str,
        message: str,
    ):
        execution = manager.run("dist_cov_c_steps", params(total=10, per_job=5, scenario=scenario))

        stats = manager.wait(execution)
        assert (stats["state"], stats["jobs_failed"]) == ("failed", 2), stats
        errors = _errors(manager, execution)
        assert all(message in e for e in errors), errors
        assert sink.ids(channel) == []


class TestStartPipelineChecks:
    @pytest.mark.parametrize(
        "scenario, message",
        [
            ("param_not_json", "param 2 of 2 is not JSON"),
            ("push_without_records", "is a PushPipeline and requires records="),
            ("plain_with_records", "is not a PushPipeline"),
            ("records_in_params", "pass the records as records=, not in params"),
            ("invalid_params", "invalid params for 'dist_cov_c_child_plain'"),
            ("empty_records", "records is empty; nothing to start"),
            ("record_not_json", "record 2 of 2 is not JSON"),
        ],
    )
    def test_a_refused_start_fails_the_job_that_asked(
        self,
        manager: Manager,
        sink: Sink,
        channel: str,
        params: Params,
        scenario: str,
        message: str,
    ):
        execution = manager.run("dist_cov_c_start", params(total=5, per_job=5, scenario=scenario))

        stats = manager.wait(execution)
        assert (stats["state"], stats["jobs_failed"]) == ("failed", 1), stats
        errors = _errors(manager, execution)
        assert all(message in e for e in errors), errors
        assert sink.ids(channel) == []
        assert not manager.stats(execution).get("child_pipelines", {}).get("runs")

    @pytest.mark.parametrize(
        "records, message",
        [("not a list", "must be a list"), ([], "must not be empty")],
    )
    def test_run_refuses_push_records_that_are_not_a_list_of_some(
        self, manager: Manager, channel: str, records: Any, message: str
    ):
        response = manager.try_run("dist_cov_c_child_push", {"run": channel, "records": records})

        assert 400 <= response.status_code < 500, response.text
        assert message in response.text

    def test_a_push_pipeline_whose_define_source_returns_neither_fails_planning(
        self, manager: Manager, channel: str
    ):
        execution = manager.run("dist_cov_c_child_badsource", {"run": channel, "records": [1, 2]})

        stats = manager.wait(execution)
        assert stats["state"] == "failed", stats
        assert "define_source must return a BaseSource or a list" in json.dumps(stats)


# --------------------------------------------------------------------------------
# Messages on reflow.jobs that are not jobs
# --------------------------------------------------------------------------------


def _invalid_count() -> float:
    text = httpx.get(WORKER_METRICS_URL, timeout=10).text
    match = re.search(
        r'^reflowfy_jobs_processed_total\{pipeline="unknown",status="invalid"\} ([0-9.e+]+)$',
        text,
        re.MULTILINE,
    )
    return float(match.group(1)) if match else 0.0


async def _produce_to_every_partition(values: List[Optional[bytes]]) -> None:
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_SERVERS,
        security_protocol=os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
        sasl_mechanism=os.getenv("KAFKA_SASL_MECHANISM", "PLAIN"),
        sasl_plain_username=os.getenv("KAFKA_SASL_USERNAME", "admin"),
        sasl_plain_password=os.getenv("KAFKA_SASL_PASSWORD", "admin-secret"),
    )
    await producer.start()
    try:
        partitions = sorted(await producer.partitions_for(JOBS_TOPIC))
        for partition in partitions:
            for value in values:
                key = b"cov-c" if value is None else None
                await producer.send_and_wait(JOBS_TOPIC, value=value, key=key, partition=partition)
    finally:
        await producer.stop()


class TestMessagesThatAreNotJobs:
    def test_workers_skip_them_count_them_and_keep_working(
        self, manager: Manager, sink: Sink, channel: str, params: Params
    ):
        before = _invalid_count()
        unknown_pipeline_job = {
            "schema_version": 2,
            "execution_id": str(uuid.uuid4()),
            "job_id": str(uuid.uuid4()),
            "pipeline_name": "dist_cov_c_no_such_pipeline",
            "source": {"type": "StaticSource", "config": {"records": [{"id": 1}]}},
            "metadata": "not a dict",
        }
        old_schema_job = {**unknown_pipeline_job, "schema_version": 1}
        asyncio.run(
            _produce_to_every_partition(
                [
                    None,  # a tombstone (sent with a key: Kafka needs one of the two)
                    b"\xff\xfe not utf-8",
                    b"{not json",
                    b"[1, 2]",
                    json.dumps(old_schema_job).encode(),
                    json.dumps(unknown_pipeline_job).encode(),
                ]
            )
        )

        # Every partition got them, so the first worker (one of the group) saw three
        # that are not jobs at all.
        deadline = time.time() + 60
        while _invalid_count() - before < 3:
            assert time.time() < deadline, f"invalid count {_invalid_count()} (was {before})"
            time.sleep(0.5)

        # The workers committed past them and still run jobs.
        execution = manager.run("dist_cov_c_api", params(total=6, per_job=3, scenario="headers_fn"))
        assert manager.wait(execution)["state"] == "completed"
        assert_exactly_once(sink, channel, ids(6))
