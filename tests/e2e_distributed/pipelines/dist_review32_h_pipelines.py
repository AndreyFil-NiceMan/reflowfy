"""Pipelines for review 32, part H, over Kafka and real workers (``test_review32_h.py``).

Same conventions as ``dist_pipelines.py``: ``run`` is the sink channel, ``sink_url`` the
sink as the workers see it.

    dist_r32h_source_error  a custom source whose ``fetch`` raises
                            ``SourceError("dist_r32h_api", "HTTP 500")`` with no
                            ``original_error`` (it used to raise a ``TypeError`` in its
                            place); ``job_retry`` retries a ``SourceError`` once
    dist_r32h_plan_records  ``define_jobs`` returns record dicts, not jobs: planning fails
                            saying how to make one job
    dist_r32h_option_hint   ``scenario="far"``: a step built with ``zzz=2`` (it takes
                            ``factor``); ``scenario="none"``: a step without options given
                            ``factor=2``; otherwise id 3 is delivered to ``/ingest/<run>``
    dist_r32h_es_sort       ``elastic_source`` with ``window_mode="range"`` over ``docs``
                            whose first sort key is not a field: ``scenario="nosort"`` (none)
                            or ``"doc"`` (``["_doc"]``); planning fails naming what it got

Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
"""

from typing import Any, Dict, List, Optional

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseSource,
    JobRetryConfig,
    Param,
    RuntimeParams,
    SourceError,
    api_destination,
    elastic_source,
    job,
    transformation,
)

SINK = "http://e2e-sink:8080"
ES = "http://es:9200"


class DistR32hParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    scenario: Annotated[NotRequired[str], Param("What to exercise", default="")]


def _ingest(params: Any, records: List[Any]) -> Any:
    return api_destination(
        url=f"{params.get('sink_url', SINK)}/ingest/{params['run']}",
        body={"records": [{"id": r["id"]} for r in records]},
    )


# --------------------------------------------------------------------------------
# SourceError with no original_error
# --------------------------------------------------------------------------------


class DistR32hRaisingSource(BaseSource):
    """One job whose fetch fails as an HTTP source would, with a two-argument SourceError."""

    def __init__(self, label: str):
        super().__init__({"label": label})

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> List[Any]:
        raise SourceError(self.config["label"], "HTTP 500")

    def health_check(self) -> bool:
        return True


class DistR32hSourceError(AbstractPipeline[DistR32hParams]):
    name = "dist_r32h_source_error"
    job_retry = JobRetryConfig(max_retries=1, backoff_seconds=0.5, max_backoff_seconds=1)

    def define_source(self, runtime_params: DistR32hParams) -> Any:
        return DistR32hRaisingSource("dist_r32h_api")

    def define_transformations(self, records: List[Any], runtime_params: DistR32hParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR32hParams) -> Any:
        return _ingest(runtime_params, records)


# --------------------------------------------------------------------------------
# define_jobs returning records, not jobs
# --------------------------------------------------------------------------------


class DistR32hPlanRecords(AbstractPipeline[DistR32hParams]):
    name = "dist_r32h_plan_records"

    def define_jobs(self, runtime_params: DistR32hParams) -> Any:
        return [{"id": 1}, {"id": 2}]  # records: each element must be one job

    def define_transformations(self, records: List[Any], runtime_params: DistR32hParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR32hParams) -> Any:
        return _ingest(runtime_params, records)


# --------------------------------------------------------------------------------
# An option nothing is close to: the error lists what the step takes
# --------------------------------------------------------------------------------


@transformation("dist_r32h_scale")
def dist_r32h_scale(
    records: List[Dict[str, Any]], runtime_params: DistR32hParams, *, factor: int
) -> List[Dict[str, Any]]:
    return [{**r, "value": r["id"] * factor} for r in records]


@transformation("dist_r32h_plain")
def dist_r32h_plain(records: List[Dict[str, Any]], runtime_params: DistR32hParams) -> List[Any]:
    return records


class DistR32hOptionHint(AbstractPipeline[DistR32hParams]):
    name = "dist_r32h_option_hint"

    def define_jobs(self, runtime_params: DistR32hParams) -> Any:
        yield job([{"id": 3}])

    def define_transformations(self, records: List[Any], runtime_params: DistR32hParams) -> Any:
        scenario = runtime_params.get("scenario")
        if scenario == "far":
            far: Dict[str, Any] = {"zzz": 2}
            return [dist_r32h_scale(**far)]
        if scenario == "none":
            given: Dict[str, Any] = {"factor": 2}
            return [dist_r32h_plain(**given)]
        return [dist_r32h_scale(factor=2)]

    def define_destination(self, records: List[Any], runtime_params: DistR32hParams) -> Any:
        return _ingest(runtime_params, records)


# --------------------------------------------------------------------------------
# elastic_source range windows whose first sort key is not a field
# --------------------------------------------------------------------------------


class DistR32hEsParams(DistR32hParams, total=False):
    es_url: Annotated[NotRequired[str], Param("Elasticsearch as the services see it", default=ES)]


class DistR32hEsSort(AbstractPipeline[DistR32hEsParams]):
    name = "dist_r32h_es_sort"

    def define_source(self, runtime_params: DistR32hEsParams) -> Any:
        query: Dict[str, Any] = {"query": {"range": {"seq": {"gte": 1, "lte": 100}}}}
        if runtime_params.get("scenario") == "doc":
            query["sort"] = ["_doc"]
        return elastic_source(
            url=runtime_params.get("es_url", ES),
            index="docs",
            base_query=query,
            size=50,
            docs_per_job=10,
            window_mode="range",
        )

    def define_transformations(self, records: List[Any], runtime_params: DistR32hEsParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR32hEsParams) -> Any:
        return _ingest(runtime_params, [r["data"] for r in records])
