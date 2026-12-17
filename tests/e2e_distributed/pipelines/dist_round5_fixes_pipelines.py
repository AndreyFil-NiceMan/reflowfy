"""Pipelines for the round-5 fixes over Kafka and real workers (``test_round5_fixes.py``).

Same conventions as ``dist_pipelines.py``: ``run`` is the sink channel, ``sink_url`` the
sink as the workers see it.

    dist_r5_push              a PushPipeline that declares a parameter (``tag``, sent beside
                              the records); ``/run`` must not warn about ``records``
    dist_r5_dedup             ``enable_duplicate_records = False``, ``dedup_key = "sku"``;
                              one job whose second record has no ``sku``
    dist_r5_traceback         a step raises an error quoting ``postgresql://reflow:<pw>@db``,
                              ``pw`` = ``"R5PW" + run`` without dashes (not a run parameter)
    dist_r5_header_newline    a header value with a newline then ``hidden``, on an
                              ``api_destination`` (``scenario="destination"``) or an
                              ``id_based_api_source`` (``scenario="source"``)
    dist_r5_forgets_return    a batch step that returns None
    dist_r5_shrink            two steps; once the first ran, ``define_transformations``
                              returns none (``scenario="shrink"``) or only the second
                              (``scenario="replace"``)

Copy into a project with ``sync_pipelines.sh`` like the other ``dist_*.py`` files.
"""

from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    Param,
    PushPipeline,
    RetryConfig,
    RuntimeParams,
    api_destination,
    id_based_api_source,
    job,
    transformation,
)

SINK = "http://e2e-sink:8080"
#: A step retry that would retry a request httpx refuses, were it not permanent.
THREE_ATTEMPTS = RetryConfig(max_attempts=3, min_wait_seconds=0.1, max_wait_seconds=1, multiplier=1)


def _sink(params: Any) -> str:
    return str(params.get("sink_url", SINK))


def _ingest(params: Any, ids: List[Any], **extra: Any) -> Any:
    url = f"{_sink(params)}/ingest/{params['run']}"
    return api_destination(
        url=url,
        body={"records": [{"id": i} for i in ids], **extra},
        dedup_identity={"url": url},
    )


def r5_password(run: str) -> str:
    """The password ``dist_r5_traceback`` quotes: not a run parameter, so not in the job."""
    return "R5PW" + run.replace("-", "")


class DistR5Params(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    scenario: Annotated[NotRequired[str], Param("What to exercise", default="ok")]


# --------------------------------------------------------------------------------
# A PushPipeline with a declared parameter
# --------------------------------------------------------------------------------


class DistR5PushParams(DistR5Params, total=False):
    tag: Annotated[NotRequired[str], Param("Sent beside the records", default="none")]


class DistR5Push(PushPipeline[DistR5PushParams]):
    name = "dist_r5_push"
    records_per_job = 10

    def define_transformations(self, records: List[Any], runtime_params: DistR5PushParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR5PushParams) -> Any:
        tag = runtime_params.get("tag", "none")
        return _ingest(runtime_params, [r.get("id") for r in records], tag=tag)


# --------------------------------------------------------------------------------
# A missing dedup_key field
# --------------------------------------------------------------------------------


class DistR5Dedup(AbstractPipeline[DistR5Params]):
    name = "dist_r5_dedup"
    enable_duplicate_records = False
    dedup_key = "sku"

    def define_jobs(self, runtime_params: DistR5Params) -> Any:
        yield job([{"sku": "a", "id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: DistR5Params) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR5Params) -> Any:
        return _ingest(runtime_params, [r.get("id") for r in records])


# --------------------------------------------------------------------------------
# A URL password in the stored traceback
# --------------------------------------------------------------------------------


@transformation("dist_r5_traceback_step")
def dist_r5_traceback_step(
    records: List[Dict[str, Any]], runtime_params: DistR5Params
) -> List[Any]:
    password = r5_password(runtime_params["run"])
    # As a driver quotes the URL it failed to reach.
    raise RuntimeError(f"could not connect to postgresql://reflow:{password}@db:5432/app")


class DistR5Traceback(AbstractPipeline[DistR5Params]):
    name = "dist_r5_traceback"

    def define_jobs(self, runtime_params: DistR5Params) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: DistR5Params) -> Any:
        return [dist_r5_traceback_step]

    def define_destination(self, records: List[Any], runtime_params: DistR5Params) -> Any:
        return _ingest(runtime_params, [r["id"] for r in records])


# --------------------------------------------------------------------------------
# A header value with a newline: api_destination, id_based_api_source
# --------------------------------------------------------------------------------


class DistR5HeaderParams(DistR5Params, total=False):
    hidden: Annotated[
        NotRequired[str], Param("Goes after a newline; never in an error", default="")
    ]


class DistR5HeaderNewline(AbstractPipeline[DistR5HeaderParams]):
    name = "dist_r5_header_newline"

    def define_source(self, runtime_params: DistR5HeaderParams) -> Any:
        headers: Dict[str, str] = {}
        if runtime_params.get("scenario") == "source":
            headers = {"X-Api-Key": f"key\n{runtime_params.get('hidden', '')}"}
        return id_based_api_source(
            base_url=f"{_sink(runtime_params)}/api/{runtime_params['run']}",
            endpoint_template="/users/{id}",
            ids=[1],
            headers=headers,
            health_check_enabled=False,
        )

    def define_transformations(self, records: List[Any], runtime_params: DistR5HeaderParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: DistR5HeaderParams) -> Any:
        headers: Dict[str, str] = {}
        if runtime_params.get("scenario") == "destination":
            headers = {"X-Api-Key": f"key\n{runtime_params.get('hidden', '')}"}
        return api_destination(
            url=f"{_sink(runtime_params)}/ingest/{runtime_params['run']}",
            body={"records": [{"id": r["data"]["id"]} for r in records]},
            headers=headers,
            health_check_enabled=False,
            retry_config=THREE_ATTEMPTS,
        )


# --------------------------------------------------------------------------------
# A batch step that returns None
# --------------------------------------------------------------------------------


@transformation("dist_r5_forgets_return")
def dist_r5_forgets_return(records: List[Dict[str, Any]], runtime_params: DistR5Params) -> None:
    for record in records:
        record["seen"] = True  # changes the records in place, then forgets to return them


class DistR5ForgetsReturn(AbstractPipeline[DistR5Params]):
    name = "dist_r5_forgets_return"

    def define_jobs(self, runtime_params: DistR5Params) -> Any:
        yield job([{"id": 1}, {"id": 2}])

    def define_transformations(self, records: List[Any], runtime_params: DistR5Params) -> Any:
        return [dist_r5_forgets_return]

    def define_destination(self, records: List[Any], runtime_params: DistR5Params) -> Any:
        return _ingest(runtime_params, [r["id"] for r in records])


# --------------------------------------------------------------------------------
# define_transformations that shrinks after a step ran
# --------------------------------------------------------------------------------


class DistR5ShrinkParams(DistR5Params, total=False):
    r5_first_ran: Annotated[bool, Param(internal=True)]  # written by dist_r5_first


@transformation("dist_r5_first")
def dist_r5_first(records: List[Dict[str, Any]], runtime_params: DistR5ShrinkParams) -> List[Any]:
    runtime_params["r5_first_ran"] = True
    return records


@transformation("dist_r5_second")
def dist_r5_second(records: List[Dict[str, Any]], runtime_params: DistR5ShrinkParams) -> List[Any]:
    return records


class DistR5Shrink(AbstractPipeline[DistR5ShrinkParams]):
    name = "dist_r5_shrink"

    def define_jobs(self, runtime_params: DistR5ShrinkParams) -> Any:
        yield job([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: DistR5ShrinkParams) -> Any:
        if not runtime_params.get("r5_first_ran"):
            return [dist_r5_first, dist_r5_second]
        return [] if runtime_params.get("scenario") == "shrink" else [dist_r5_second]

    def define_destination(self, records: List[Any], runtime_params: DistR5ShrinkParams) -> Any:
        return _ingest(runtime_params, [r["id"] for r in records])
