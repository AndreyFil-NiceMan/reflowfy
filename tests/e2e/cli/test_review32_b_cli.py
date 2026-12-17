"""Review 32 B: a source's repr hides its credentials where `reflowfy test` shows it, the
`reflowfy` executable in a scaffolded project with the E2E stack up.

`reflowfy test` prints the job plan's source (``🔌 Source: SqlSource(config=…)``) at every
verbosity, in full under ``-vv``. Two sources:

- a ``sql_source`` on the stack's Postgres, its ``connection_url`` holding the password:
  shown as ``user:***@host``, and the run reads its row;
- a custom ``BaseSource`` declaring ``secret_fields = ("license",)``: a field whose name
  says nothing of a credential is shown as ``***`` because the source declared it.
"""

import uuid
from urllib.parse import urlsplit

from tests.cli.conftest import Project
from tests.e2e.cli.conftest import SQL, live_env

SQL_PIPELINE = """
import os
from typing import Any, List

from reflowfy import AbstractPipeline, RuntimeParams, console_destination, sql_source


class R32bSqlRepr(AbstractPipeline[RuntimeParams]):
    name = "cli_r32b_sql_repr"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return sql_source(os.environ["SQL_CONNECTION_URL"], "SELECT 7 AS r32b_value")

    def define_transformations(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: RuntimeParams) -> Any:
        return console_destination()
"""

CUSTOM_PIPELINE = """
from typing import Any, Dict, List, Optional

from reflowfy import AbstractPipeline, BaseSource, RuntimeParams, console_destination


class R32bLicensed(BaseSource):
    secret_fields = ("license",)

    def __init__(self, license: str, region: str):
        super().__init__({"license": license, "region": region})

    def fetch(self, runtime_params: Dict[str, Any], limit: Optional[int] = None) -> Any:
        return [{"region": self.config["region"]}]

    def health_check(self) -> bool:
        return True


class R32bLicensedRepr(AbstractPipeline[RuntimeParams]):
    name = "cli_r32b_custom_repr"

    def define_source(self, runtime_params: RuntimeParams) -> Any:
        return R32bLicensed("@@LICENSE@@", "eu-r32b")

    def define_transformations(self, records: List[Any], runtime_params: Any) -> Any:
        return []

    def define_destination(self, records: List[Any], runtime_params: Any) -> Any:
        return console_destination()
"""


def flat(text: str) -> str:
    return " ".join(text.split())


def test_a_sql_sources_repr_hides_the_url_password(project: Project) -> None:
    project.write_pipeline("cli_r32b_sql_repr", SQL_PIPELINE)
    url = urlsplit(SQL)
    assert url.password, f"SQL_CONNECTION_URL has no password to hide: {SQL}"

    result = project.cli("test", "cli_r32b_sql_repr", "--no-input", "-vv", env=live_env())

    assert result.code == 0, str(result)
    shown = flat(result.text)
    assert "Source: SqlSource(config={" in shown, str(result)
    # The repr printed the source's config as is, the connection URL's password with it.
    assert f"'connection_url': 'postgresql://{url.username}:***@{url.hostname}:{url.port}" in (
        shown
    ), str(result)
    assert f"{url.username}:{url.password}@" not in result.text, str(result)
    assert '"r32b_value": 7' in shown, str(result)  # the row was read: the URL still works


def test_a_custom_sources_declared_secret_field_is_hidden(project: Project) -> None:
    license_key = f"R32BLICENSE{uuid.uuid4().hex}"  # a fake value, in the source only
    project.write_pipeline(
        "cli_r32b_custom_repr", CUSTOM_PIPELINE.replace("@@LICENSE@@", license_key)
    )

    result = project.cli("test", "cli_r32b_custom_repr", "--no-input", "-vv", env=live_env())

    assert result.code == 0, str(result)
    shown = flat(result.text)
    # "license" says nothing of a credential: only the declaration hides it.
    assert "Source: R32bLicensed(config={'license': '***', 'region': 'eu-r32b'})" in shown, str(
        result
    )
    assert license_key not in result.text, str(result)
    assert '"region": "eu-r32b"' in shown, str(result)  # the record was fetched and sent
