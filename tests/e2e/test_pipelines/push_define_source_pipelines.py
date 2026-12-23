"""E2E pipelines for ``define_source`` in a PushPipeline (``tests/e2e/test_push_define_source.py``).

- ``e2e_key_parent``: sends ``rows`` to ``e2e_key_child`` with ``pipeline_destination``,
  so whole records, ``{"data": {...}}``.
- ``e2e_key_child``: takes the ids out of the records ``define_source`` gets. ``reader``
  says what it fetches with them: ``elastic`` (a ``terms`` query), ``template`` (a query
  template naming a pushed record, scored by a script), ``api`` (one request per id);
  ``api_pushed`` names no ids, so the source takes the pushed ones;
  ``whole_elastic`` / ``whole_api`` hand the source the whole records, a mistake.
- ``e2e_key_each``: the same, one record and so one ``define_source`` call per job.
- ``e2e_key_old``: ``define_source(self, runtime_params)``, the form up to 1.2.0.
- ``e2e_key_checked``: its own ``validate_parameters`` reads the pushed records;
  its ``define_source`` hands them back as the job's records.
"""

import os
from typing import Any, Dict, List

from typing_extensions import Annotated, NotRequired

from reflowfy import (
    AbstractPipeline,
    BaseSource,
    Param,
    PushPipeline,
    RuntimeParams,
    api_destination,
    elastic_source,
    id_based_api_source,
    mock_source,
    pipeline_destination,
)

ES_URL = os.getenv("ELASTICSEARCH_URL", "http://reflofy-e2e-elasticsearch:9200")
API_URL = os.getenv("MOCK_API_URL", "http://reflofy-e2e-mock-api:8092")
MOCK_BASE = os.getenv("MOCK_HTTP_URL", "http://reflofy-e2e-mock-http:8091/webhook").rsplit(
    "/webhook", 1
)[0]


class KeyParams(RuntimeParams, total=False):
    run: Annotated[NotRequired[str], Param(default="x")]
    index: Annotated[NotRequired[str], Param(default="e2e-push-source")]
    reader: Annotated[NotRequired[str], Param(default="elastic")]


class KeyParentParams(KeyParams, total=False):
    child: Annotated[NotRequired[str], Param(default="e2e_key_child")]
    also: Annotated[NotRequired[bool], Param("Send to the mock too", default=False)]
    rows: Annotated[NotRequired[List[Dict[str, Any]]], Param("Rows to send", default=[])]


def _sent(params: KeyParams) -> Any:
    return api_destination(f"{MOCK_BASE}/gaps/{params.get('run', 'x')}/dest", per_record=True)


class E2EKeyParent(AbstractPipeline[KeyParentParams]):
    name = "e2e_key_parent"

    def define_source(self, runtime_params: KeyParentParams) -> BaseSource:
        return mock_source(runtime_params.get("rows", []))

    def define_transformations(self, records: List[Any], runtime_params: KeyParentParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: KeyParentParams) -> Any:
        given: Dict[str, Any] = dict(runtime_params)
        child = pipeline_destination(
            given["child"], params={key: given[key] for key in ("run", "index", "reader")}
        )
        return [_sent(runtime_params), child] if runtime_params.get("also") else child


class E2EKeyChild(PushPipeline[KeyParams]):
    name = "e2e_key_child"

    def define_source(self, records: List[Any], runtime_params: KeyParams) -> BaseSource:
        reader = runtime_params.get("reader", "elastic")
        if reader == "whole_api":
            return id_based_api_source(API_URL, "/users/{id}", ids=records)
        if reader == "api_pushed":
            return id_based_api_source(API_URL, "/users/{id}")
        if reader == "whole_elastic":
            query: Dict[str, Any] = {"bool": {"filter": [{"terms": {"id": records}}]}}
        else:
            ids = [r["data"]["id"] for r in records]
            if reader == "api":
                return id_based_api_source(API_URL, "/users/{id}", ids=ids)
            query = {"terms": {"id": ids}}
        if reader == "template":
            # A script's params and an aggregation may hold lists of objects of their own.
            params = {"terms": {"weights": [{"times": 2}]}}
            script = {"source": "params.terms.weights[0].times", "params": params}
            found = {"term": {"id": "{{ pushed_records[0].data.id }}"}}
            query = {"script_score": {"query": found, "script": script}}
            by_id = {"terms": {"field": "id", "order": [{"_count": "desc"}]}}
            return elastic_source(
                url=ES_URL,
                index=runtime_params.get("index", "e2e-push-source"),
                base_query={"query": query, "aggs": {"by_id": by_id}},
            )
        index = runtime_params.get("index", "e2e-push-source")
        return elastic_source(url=ES_URL, index=index, base_query={"query": query})

    def define_transformations(self, records: List[Any], runtime_params: KeyParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: KeyParams) -> Any:
        return _sent(runtime_params)


class E2EKeyEach(E2EKeyChild):
    name = "e2e_key_each"
    records_per_job = 1


class E2EKeyChecked(PushPipeline[KeyParams]):
    name = "e2e_key_checked"

    def validate_parameters(self, runtime_params: KeyParams) -> List[str]:
        errors = super().validate_parameters(runtime_params)
        records = runtime_params.get("records") or []
        bad = [i for i, r in enumerate(records, 1) if not r.get("data", {}).get("id")]
        return errors + [f"record {i}: no id" for i in bad]

    def define_source(self, records: List[Any], runtime_params: KeyParams) -> Any:
        return super().define_source(records, runtime_params)  # the records as they are

    def define_transformations(self, records: List[Any], runtime_params: KeyParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: KeyParams) -> Any:
        return _sent(runtime_params)


class E2EKeyOld(PushPipeline[KeyParams]):
    name = "e2e_key_old"

    def define_source(  # pyright: ignore[reportIncompatibleMethodOverride]
        self, runtime_params: KeyParams
    ) -> BaseSource:
        return mock_source([r["data"] for r in runtime_params.get("pushed_records", [])])

    def define_transformations(self, records: List[Any], runtime_params: KeyParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: KeyParams) -> Any:
        return _sent(runtime_params)
