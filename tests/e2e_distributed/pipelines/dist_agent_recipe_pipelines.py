"""Distributed E2E pipeline shaped like the docs' ``recipes`` page (which agents read from the reflowfy-docs MCP server).

A custom source (one job per page, a ``secret()`` token that must exist on the workers), a
per-record step that drops a record with a reason, a per-record router and ``dedup_key`` on
records the source wrapped. The page data is generated, so there is no outside service.

Copied into a project with ``sync_pipelines.sh``.
"""

import os
from typing import Any, Dict, Iterator, List, Optional

from typing_extensions import Annotated, NotRequired, Required

from reflowfy import (
    AbstractPipeline,
    BaseSource,
    JobRetryConfig,
    Param,
    Records,
    RuntimeParams,
    SkipRecord,
    api_destination,
    destination,
    secret,
    transformation,
)

SINK = "http://e2e-sink:8080"
os.environ.setdefault("DIST_RECIPE_TOKEN", "dist-recipe-token")  # manager and workers import this
REGIONS = ["eu", "us", "br"]


class DistRecipeSource(BaseSource):
    secret_fields = ("token",)

    def __init__(self, token: Any, pages: int, per_page: int, page: int = 1):
        super().__init__({"token": token, "pages": pages, "per_page": per_page, "page": page})

    def split(self, runtime_params: Dict[str, Any]) -> Iterator["DistRecipeSource"]:
        c = self.config
        for page in range(1, c["pages"] + 1):
            yield DistRecipeSource(c["token"], c["pages"], c["per_page"], page)

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> List[Any]:
        c = self.config
        if str(c["token"]) != "dist-recipe-token":  # the worker resolved the reference
            raise ValueError("secret was not resolved on the worker")
        first = (c["page"] - 1) * c["per_page"] + 1
        return [
            {
                "data": {
                    "id": i,
                    "region": REGIONS[i % 3],
                    "cents": i * 100,
                    "email": None if i % 10 == 0 else f"u{i}@x",
                }
            }
            for i in range(first, first + c["per_page"])
        ]

    def health_check(self) -> bool:
        return True


class RecipeParams(RuntimeParams, total=False):
    run: Required[str]
    sink_url: Annotated[
        NotRequired[str], Param("Sink base URL as the workers see it", default=SINK)
    ]
    pages: Annotated[NotRequired[int], Param("Pages (jobs)", default=4)]
    per_page: Annotated[NotRequired[int], Param("Records per page", default=10)]


@transformation("dist_recipe_priced", per_record=True)
def dist_recipe_priced(record: Any, runtime_params: RecipeParams) -> Any:
    data = dict(record["data"])
    if not data.get("email"):
        raise SkipRecord("missing email")
    data["amount"] = data["cents"] / 100
    return {"data": data}


@destination("dist_recipe_by_region", per_record=True)
def dist_recipe_by_region(record: Any, runtime_params: RecipeParams) -> Any:
    channel = f"{runtime_params['run']}-{record['data']['region']}"
    sink = str(runtime_params.get("sink_url", SINK))
    return api_destination(
        url=f"{sink}/record/{channel}/{{data.id}}", method="PUT", per_record=True, body_field="data"
    )


class DistAgentRecipe(AbstractPipeline[RecipeParams]):
    name = "dist_agent_recipe"
    enable_duplicate_records = False
    dedup_key = staticmethod(lambda record, params: record["data"]["id"])
    job_retry = JobRetryConfig(max_retries=2, backoff_seconds=1)

    def define_source(self, runtime_params: RecipeParams) -> Any:
        return DistRecipeSource(
            secret("DIST_RECIPE_TOKEN"),
            int(runtime_params.get("pages", 4)),
            int(runtime_params.get("per_page", 10)),
        )

    def define_transformations(self, records: Records, runtime_params: RecipeParams) -> Any:
        return [dist_recipe_priced]

    def define_destination(self, records: Records, runtime_params: RecipeParams) -> Any:
        return dist_recipe_by_region
