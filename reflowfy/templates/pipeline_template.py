"""
A sample pipeline: made-up users in, the active ones out, their names in capitals.

It needs no Docker, Kafka or database, so it runs right away:

    reflowfy test simple_test_pipeline

A pipeline registers itself; there is nothing else to call.
"""

from typing import Optional

from typing_extensions import override

from reflowfy import (
    AbstractPipeline,
    BaseDestination,
    BaseSource,
    Record,
    Records,
    RuntimeParams,
    Transformations,
    console_destination,
    mock_source,
    transformation,
)
from reflowfy.sources.mock import generate_sample_data

SAMPLE_DATA = generate_sample_data(count=500)


# A step's name is unique in the project, hence the pipeline's name in front.
@transformation(name="simple_test_pipeline_filter_active_users", per_record=True)
def filter_active_users(record: Record, runtime_params: RuntimeParams) -> Optional[Record]:
    """Keep the active users: returning None drops the record."""
    return record if record["data"].get("active") else None


@transformation(name="simple_test_pipeline_uppercase_names", per_record=True)
def uppercase_names(record: Record, runtime_params: RuntimeParams) -> Record:
    """Write the names in capitals."""
    user = record["data"]
    names = {key: user[key].upper() for key in ("first_name", "last_name") if key in user}
    return {**record, "data": {**user, **names}}


class SimpleTestParams(RuntimeParams, total=False):
    """The parameters a run accepts, on top of the built-in ones. Declare yours as types;
    each is checked, documented in Swagger and asked for by `reflowfy test`:

        env: Required[Literal["dev", "prod"]]
        limit: Annotated[NotRequired[int], Param("Max rows", default=100)]

    (Literal is in typing; Annotated, NotRequired and Required in typing_extensions; Param
    in reflowfy.)
    """


class SimpleTestPipeline(AbstractPipeline[SimpleTestParams]):
    """The hooks below are all a pipeline needs."""

    name = "simple_test_pipeline"
    rate_limit = 600  # jobs per minute

    @override
    def define_source(self, runtime_params: SimpleTestParams) -> BaseSource:
        """Where the records come from: elastic_source, sql_source, s3_source, ..."""
        return mock_source(data=SAMPLE_DATA, batch_size=10)  # 10 records per job

    @override
    def define_transformations(
        self, records: Records, runtime_params: SimpleTestParams
    ) -> Transformations:
        """What happens to them, in this order. A step to share between pipelines goes in
        its own file: see src/transformations/example_transform.py."""
        return [filter_active_users, uppercase_names]

    @override
    def define_destination(
        self, records: Records, runtime_params: SimpleTestParams
    ) -> BaseDestination:
        """Where they go: kafka_destination, api_destination, ..."""
        return console_destination(pretty_print=True, max_records_display=10)
