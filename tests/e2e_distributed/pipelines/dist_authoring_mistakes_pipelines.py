"""dist_hook_mistakes: a hook, chosen by ``mistake``, returns what an author who slipped
would (tests/e2e_distributed/test_authoring_mistakes.py). Typed ``Any``: a type checker refuses each of these otherwise.
"""

from typing import Any, Literal

from typing_extensions import Annotated, NotRequired

from reflowfy import AbstractPipeline, Param, Records, RuntimeParams, console_destination
from reflowfy.sources.mock import mock_source


class DistHookMistakesParams(RuntimeParams, total=False):
    mistake: Annotated[
        NotRequired[Literal["none", "source", "steps", "plain_step", "destination"]],
        Param("What goes wrong", default="none"),
    ]


def not_decorated(records: Records, runtime_params: DistHookMistakesParams) -> Records:
    return records


class DistHookMistakes(AbstractPipeline[DistHookMistakesParams]):
    name = "dist_hook_mistakes"

    def define_source(self, runtime_params: DistHookMistakesParams) -> Any:
        if runtime_params.get("mistake") != "source":
            return mock_source(data=[{"id": 1}, {"id": 2}])

    def define_transformations(
        self, records: Records, runtime_params: DistHookMistakesParams
    ) -> Any:
        if runtime_params.get("mistake") == "steps":
            return None
        return [not_decorated] if runtime_params.get("mistake") == "plain_step" else []

    def define_destination(self, records: Records, runtime_params: DistHookMistakesParams) -> Any:
        if runtime_params.get("mistake") != "destination":
            return console_destination()
