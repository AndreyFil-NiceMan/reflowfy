"""``load_query`` and a source inside a ``@transformation``, in a project made by ``init``.

The command runs from the project folder, while the queries are in ``src/queries``.
"""

import json
import sqlite3

STEP = """
from typing import Any

from reflowfy import load_query, sql_source, transformation


@transformation(per_record=True)
async def add_customer(record: Any, runtime_params: Any) -> Any:
    source = sql_source("sqlite:///shop.db", load_query("customer_by_id.sql"))
    rows = await source.fetch_async({**runtime_params, "customer_id": record["data"]["id"]})
    return {**record, "customer": rows[0]["data"]["name"] if rows else None}
"""

PIPELINE = """
from typing import Any, List

from reflowfy import AbstractPipeline, RuntimeParams, console_destination, mock_source
from transformations.add_customer import add_customer
from transformations.record_seen import record_seen


class WithCustomers(AbstractPipeline[RuntimeParams]):
    name = "with_customers"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return mock_source([{"id": "1"}, {"id": "{{ 1 }}"}])

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return [add_customer, record_seen]

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()
"""


def test_a_decorated_step_loads_its_query_and_reads_a_source(project):
    from tests.cli import pipelines as P

    with sqlite3.connect(project.path / "shop.db") as db:
        db.execute("create table customers (id text, name text)")
        db.execute("insert into customers values ('1', 'Dana')")
    db.close()
    project.write(
        "src/queries/shop/customer_by_id.sql",
        "SELECT name FROM customers WHERE id = {{ customer_id }}",
    )
    project.write_pipeline("record_seen", P.RECORDER, folder="transformations")
    project.write_pipeline("add_customer", STEP, folder="transformations")
    project.write_pipeline("with_customers", PIPELINE)

    result = project.cli("test", "with_customers", "--no-input", "--dry-run", "--json")

    assert result.code == 0, str(result)
    # The second id is data: rendered as a template it would have found customer 1.
    assert [r["customer"] for r in project.seen()[0]["records"]] == ["Dana", None]
    assert json.loads(result.out)
