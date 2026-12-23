"""``reflowfy validate`` and ``reflowfy test`` on what used to pass, or stop, in silence:
a project file that ends the process, a broken package, a lookup whose types a fixture lost."""

import json
import shutil

from tests.cli.conftest import Project
from tests.e2e.cli.conftest import live_env

SCRIPT = """
import sys

print("a script without a __main__ guard")
sys.exit(0)
"""

PRICES = '''
import os
from decimal import Decimal
from typing import Any, List, Optional

from reflowfy import (
    AbstractPipeline, AsyncSource, Records, RuntimeParams, console_destination, mock_source, sql_source,
    transformation,
)


@transformation
def add_price(records: Records, runtime_params: RuntimeParams) -> Records:
    """Adds a Decimal and a date the database returned: text would fail here."""
    rows = sql_source(
        os.environ["SQL_CONNECTION_URL"],
        "SELECT 19.99::numeric AS price, DATE '2026-01-31' AS day, 'eur' AS unit, '\\\\x00ff'::bytea AS raw",
    ).fetch(runtime_params)
    row = rows[0]["data"]
    for record in records:
        record["price"] = float(row["price"] * 2)
        record["year"] = row["day"].year
        record["size"] = len(bytes(row["raw"]))
        record["unit"] = row["unit"]
    return records


class Rates(AsyncSource):
    """A source of the project's own, read without blocking the job."""

    def __init__(self) -> None:
        super().__init__({})

    async def fetch_async(self, runtime_params: Any, limit: Optional[int] = None) -> List[Any]:
        return [{"data": {"rate": Decimal("1.5"), "raw": Shape() if SHAPES else None}}]

    def health_check(self) -> bool:
        return True


SHAPES = bool(os.environ.get("CLI_FAULT_SHAPES"))


class Shape:
    pass


@transformation
async def add_rate(records: Records, runtime_params: RuntimeParams) -> Records:
    [rate] = await Rates().fetch_async(runtime_params)
    return [{**record, "rate": float(rate["data"]["rate"] * 2)} for record in records]


class Prices(AbstractPipeline[RuntimeParams]):
    name = "cli_fault_prices"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return mock_source([{"id": 1}])

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return [add_price, add_rate]

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()
'''


def test_a_file_that_ends_the_process_is_a_problem_of_the_project(project: Project):
    project.write_pipeline("cli_fault_script", SCRIPT)
    result = project.cli("validate", env=live_env())
    assert result.code == 1, str(result)
    assert "cli_fault_script.py" in result.text and "SystemExit" in result.text, str(result)


def test_a_folder_whose_init_fails_is_a_problem_of_the_project(project: Project):
    """It was read as a folder that is not there: the project had no pipelines."""
    project.write("src/transformations/__init__.py", "raise RuntimeError('broken package')\n")
    result = project.cli("validate", env=live_env())
    assert result.code == 1, str(result)
    assert "broken package" in result.text, str(result)


def test_a_folder_that_is_not_there_is_none_and_a_missing_package_is_a_problem(project: Project):
    shutil.rmtree(project.path / "src/transformations")
    result = project.cli("validate", env=live_env())
    assert result.code == 0, str(result)
    project.write("src/transformations/__init__.py", "import not_installed_here\n")
    result = project.cli("validate", env=live_env())
    assert result.code == 1, str(result)
    assert "not_installed_here" in result.text, str(result)


def test_a_traceback_does_not_quote_a_password(project: Project):
    broken = "raise RuntimeError('cannot reach postgresql://app:hid/den@db/x')\n"
    project.write_pipeline("cli_fault_broken", broken)
    result = project.cli("test", "my_pipeline", "--no-input", "-v", env=live_env())
    logged, _, _ = result.text.partition("❌")  # then the author's own error, as they wrote it
    assert "Traceback" in logged and "app:***@db/x" in logged, str(result)
    assert "hid/den" not in logged, str(result)


def test_a_fixture_gives_a_step_the_types_its_lookup_returned(project: Project):
    project.write_pipeline("cli_fault_prices", PRICES)
    fixture = "tests/fixtures/prices.json"
    args = ("test", "cli_fault_prices", "--no-input")
    saved = project.cli(*args, "--save-fixture", fixture, env=live_env())
    assert saved.code == 0, str(saved)
    assert '{"$python": ["Decimal", "19.99"]}' in json.dumps(
        json.loads((project.path / fixture).read_text())
    )
    replayed = project.cli(*args, "--fixture", fixture, env=live_env())
    assert replayed.code == 0 and "Matches" in replayed.text, str(replayed)
    shapes = {**live_env(), "CLI_FAULT_SHAPES": "1"}
    refused = project.cli(*args, "--save-fixture", "tests/fixtures/shapes.json", env=shapes)
    assert refused.code == 1 and "gives a Shape, which a fixture cannot" in refused.text, str(
        refused
    )
