"""E2E pipelines for ``record_key`` (``tests/e2e/test_record_key.py``).

- ``e2e_key_parent``: sends ``rows`` to ``e2e_key_child`` with ``pipeline_destination``,
  so whole records, ``{"data": {...}}``.
- ``e2e_key_child``: a PushPipeline with ``record_key = "data.id"``. ``reader`` says what
  ``define_source`` fetches with the keys: ``elastic`` (a ``terms`` query), ``template``
  (a query template naming a pushed key, scored by a script), ``api`` (one request per key, ids left out);
  ``whole_elastic`` / ``whole_api`` hand the source the whole records, a mistake.
- ``e2e_key_fixture``: the child with a source that needs no service.
- ``e2e_key_checked``: its own ``validate_parameters`` reads the pushed records.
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
    index: Annotated[NotRequired[str], Param(default="e2e-record-key")]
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
    record_key = "data.id"

    def define_source(self, runtime_params: KeyParams) -> BaseSource:
        reader = runtime_params.get("reader", "elastic")
        whole = runtime_params.get("pushed_records", [])
        if reader == "api":
            return id_based_api_source(API_URL, "/users/{id}")
        if reader == "whole_api":
            return id_based_api_source(API_URL, "/users/{id}", ids=whole)
        query: Dict[str, Any] = {"terms": {"id": runtime_params.get("pushed_keys", [])}}
        if reader == "whole_elastic":
            query = {"bool": {"filter": [{"terms": {"id": whole}}]}}
        if reader == "template":
            # A script's params and an aggregation may hold lists of objects of their own.
            params = {"terms": {"weights": [{"times": 2}]}}
            script = {"source": "params.terms.weights[0].times", "params": params}
            found = {"term": {"id": "{{ pushed_keys[0] }}"}}
            query = {"script_score": {"query": found, "script": script}}
            by_id = {"terms": {"field": "id", "order": [{"_count": "desc"}]}}
            return elastic_source(
                url=ES_URL,
                index=runtime_params.get("index", "e2e-record-key"),
                base_query={"query": query, "aggs": {"by_id": by_id}},
            )
        index = runtime_params.get("index", "e2e-record-key")
        return elastic_source(url=ES_URL, index=index, base_query={"query": query})

    def define_transformations(self, records: List[Any], runtime_params: KeyParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: KeyParams) -> Any:
        return _sent(runtime_params)


class E2EKeyChecked(PushPipeline[KeyParams]):
    name = "e2e_key_checked"

    def validate_parameters(self, runtime_params: KeyParams) -> List[str]:
        errors = super().validate_parameters(runtime_params)
        records = runtime_params.get("records") or []
        bad = [i for i, r in enumerate(records, 1) if not isinstance(r, dict) or "data" not in r]
        return errors + [f"record {i}: no data" for i in bad]

    def define_transformations(self, records: List[Any], runtime_params: KeyParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: KeyParams) -> Any:
        return _sent(runtime_params)


class E2EKeyFixture(PushPipeline[KeyParams]):
    name = "e2e_key_fixture"
    record_key = "data.id"

    def define_source(self, runtime_params: KeyParams) -> BaseSource:
        return mock_source([{"found": True} for _ in runtime_params.get("pushed_keys", [])])

    def define_transformations(self, records: List[Any], runtime_params: KeyParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: KeyParams) -> Any:
        return _sent(runtime_params)
