"""``check_messages``: what a send would build, built without sending.

``reflowfy test --dry-run`` (``execute(send=False)``) calls it, so a key, header or
URL template with no field fails the dry run as it fails the real send.
"""

from typing import Any, Iterator, List

import pytest

from reflowfy import AbstractPipeline, RuntimeParams, api_destination, destination, fan_out
from reflowfy.core.exceptions import PermanentDestinationError
from reflowfy.core.record_templates import TemplateError
from reflowfy.destinations.console import ConsoleDestination
from reflowfy.destinations.kafka import kafka_destination
from reflowfy.sources.mock import MockSource
from reflowfy.testing import run_pipeline
from testing_support import isolated_registry

RECORDS: List[Any] = [{"id": 1, "tenant": "a"}, {"id": 2}]


@pytest.fixture(autouse=True)
def registry() -> Iterator[None]:
    with isolated_registry():
        yield


class TestDestinations:
    def test_kafka_builds_keys_headers_and_values(self) -> None:
        kafka_destination(
            topic="t", bootstrap_servers="localhost:1", key="{id}", headers={"t": "{id}"}
        ).check_messages(RECORDS)

        with pytest.raises(TemplateError, match="key placeholder {tenant}.*record 2 of 2"):
            kafka_destination(
                topic="t", bootstrap_servers="localhost:1", key="{tenant}"
            ).check_messages(RECORDS)
        with pytest.raises(TemplateError, match="header 't' placeholder {tenant}"):
            kafka_destination(
                topic="t", bootstrap_servers="localhost:1", headers={"t": "{tenant}"}
            ).check_messages(RECORDS)
        with pytest.raises(ValueError, match="record 1 of 1 is not JSON serializable"):
            kafka_destination(topic="t", bootstrap_servers="localhost:1").check_messages(
                [{"x": object()}]
            )

    def test_a_per_record_api_builds_its_urls(self) -> None:
        api_destination(url="http://h/{id}").for_each_record().check_messages(RECORDS)
        with pytest.raises(TemplateError, match="url placeholder {tenant}"):
            api_destination(url="http://h/{tenant}").for_each_record().check_messages(RECORDS)

    def test_a_batch_api_and_others_build_nothing(self) -> None:
        api_destination(url="http://h/x", body={"n": 2}).check_messages(RECORDS)
        ConsoleDestination().check_messages(RECORDS)

    @pytest.mark.parametrize(
        "given",
        [{"body": {"at": object()}}, {"body": {}, "url": "http://h:port/x", "params": {"a": 1}}],
    )
    async def test_a_batch_api_refuses_what_its_send_would(self, given: Any) -> None:
        api = api_destination(**{"url": "http://h/x", **given})
        with pytest.raises(PermanentDestinationError, match="Invalid request") as dry:
            api.check_messages(RECORDS)
        with pytest.raises(PermanentDestinationError) as sent:
            await api.send(RECORDS)
        assert str(dry.value) == str(sent.value)


@destination(per_record=True)
def cm_route(record: Any, runtime_params: Any) -> Any:
    return kafka_destination(topic="t", bootstrap_servers="localhost:1", key="{tenant}")


class Keyed(AbstractPipeline[RuntimeParams]):
    name = "cm_keyed"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return MockSource(RECORDS)

    def define_transformations(self, records: Any, runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return kafka_destination(topic="t", bootstrap_servers="localhost:1", key="{tenant}")


class Routed(Keyed):
    name = "cm_routed"

    def define_destination(self, records: Any, runtime_params: Any) -> Any:
        return cm_route


@pytest.mark.parametrize("pipeline", ["cm_keyed", "cm_routed"])
def test_a_run_that_does_not_send_fails_where_the_send_would(pipeline: str) -> None:
    result = run_pipeline(pipeline, send=False)

    assert isinstance(result.error, TemplateError)
    assert "key placeholder {tenant}" in str(result.error)


@pytest.mark.parametrize("optional", [True, False])
def test_an_optional_destination_that_refuses_fails_alone(optional: bool) -> None:
    """As in the send; without ``optional`` the same request fails the dry run."""
    refused = api_destination(url="http://h/x", body={"at": object()})

    class FannedOut(Keyed):
        name = "cm_fanned_out"

        def define_destination(self, records: Any, runtime_params: Any) -> Any:
            return fan_out(ConsoleDestination(), refused, optional=[refused] if optional else [])

    result = run_pipeline(FannedOut, send=False)

    if optional:
        assert result.error is None
        assert result.jobs[0].destination.failed_optional == ["ApiDestination"]
    else:
        assert isinstance(result.error, PermanentDestinationError)
