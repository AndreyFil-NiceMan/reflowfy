from fastapi import FastAPI

from reflowfy import Destinations, Records
from reflowfy.api.routes import create_pipeline_routes
from reflowfy.core.abstract_pipeline import AbstractPipeline
from reflowfy.core.runtime_params import RuntimeParams


class _Described(AbstractPipeline[RuntimeParams]):
    name = "described_openapi"
    description = "Moves widgets from A to B."

    def define_source(self, runtime_params):  # type: ignore[no-untyped-def]
        raise NotImplementedError

    def define_transformations(self, records, runtime_params):  # type: ignore[no-untyped-def]
        return []

    def define_destination(self, records: Records, runtime_params: RuntimeParams) -> Destinations:
        raise NotImplementedError


def test_description_in_swagger():
    app = FastAPI()
    create_pipeline_routes(app, _Described(), None)
    paths = app.openapi()["paths"]
    run = paths["/pipelines/described_openapi/run"]["post"]
    assert run["description"].startswith("Moves widgets from A to B.")


def test_no_description_is_fine():
    class _Plain(_Described):
        name = "plain_openapi"
        description = ""

    app = FastAPI()
    create_pipeline_routes(app, _Plain(), None)
    run = app.openapi()["paths"]["/pipelines/plain_openapi/run"]["post"]
    assert run["description"].startswith("Execute plain_openapi")
    assert AbstractPipeline.description == ""


def test_rate_limit_default_in_swagger():
    class _Limited(_Described):
        name = "limited_openapi"
        rate_limit = 3000

    app = FastAPI()
    create_pipeline_routes(app, _Limited(), None)
    params = app.openapi()["paths"]["/pipelines/limited_openapi/run"]["post"]["parameters"]
    rl = next(p for p in params if p["name"] == "rate_limit")
    assert "Pipeline default: 3000" in rl["description"]
