"""What the API gives the web UI: its files at /ui (api/ui.py), GET /config, and a GET
/pipelines that says what each pipeline is without handing out credentials."""

import logging
from pathlib import Path
from typing import Any, Iterator

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from reflowfy import __version__
from reflowfy.api import app as api_app
from reflowfy.api import ui
from reflowfy.core.abstract_pipeline import AbstractPipeline, ScheduledRun
from reflowfy.core.api_auth import install_api_auth
from reflowfy.core.push_pipeline import PushPipeline
from reflowfy.core.registry import pipeline_registry
from reflowfy.core.runtime_params import RuntimeParams
from reflowfy.core.secrets import REDACTED

TOKEN = "ui-token"


@pytest.fixture
def ui_dir(tmp_path: Path) -> Path:
    (tmp_path / "index.html").write_text("<!doctype html><title>Reflowfy</title>")
    (tmp_path / "assets").mkdir()
    (tmp_path / "assets" / "app.js").write_text("console.log(1)")
    return tmp_path


def _app() -> FastAPI:
    app = FastAPI()
    install_api_auth(app, service="api")

    @app.get("/data")
    def data() -> Any:
        return {"ok": True}

    return app


class TestServingTheUi:
    def test_the_files_are_served_with_a_strict_policy_and_no_token(
        self, monkeypatch, ui_dir, caplog
    ):
        monkeypatch.setenv(ui.UI_DIR_ENV, str(ui_dir))
        monkeypatch.setenv("REFLOWFY_API_TOKEN", TOKEN)
        monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)
        app = _app()

        with caplog.at_level(logging.INFO, logger="reflowfy.api.ui"):
            assert ui.mount_ui(app) is True
        client = TestClient(app)

        page = client.get("/ui/")
        script = client.get("/ui/assets/app.js")
        assert (page.status_code, script.status_code) == (200, 200)
        assert "Reflowfy" in page.text
        policy = page.headers["content-security-policy"]
        assert "default-src 'self'" in policy and "frame-ancestors 'none'" in policy
        assert script.headers["x-content-type-options"] == "nosniff"
        # A new tab after an upgrade asks for the page, which names the new script.
        assert page.headers["cache-control"] == "no-cache"
        assert "immutable" in script.headers["cache-control"]
        assert client.get("/ui", follow_redirects=False).status_code in (307, 308)
        # The files are open; the data is not.
        assert client.get("/data").status_code == 401
        assert any(getattr(r, "event", "") == "ui_served" for r in caplog.records)

    def test_every_answer_under_the_ui_carries_the_policy_a_404_and_a_405_too(
        self, monkeypatch, ui_dir
    ):
        """StaticFiles raises for a missing file or a wrong method; its handler answers, so
        headers set on the returned file never reached those answers."""
        monkeypatch.setenv(ui.UI_DIR_ENV, str(ui_dir))
        app = _app()
        assert ui.mount_ui(app) is True
        client = TestClient(app)

        missing = client.get("/ui/assets/gone.js")
        posted = client.post("/ui/")
        assert (missing.status_code, posted.status_code) == (404, 405)
        for answer in (missing, posted, client.get("/ui/")):
            for name, value in ui.UI_HEADERS.items():
                assert answer.headers[name] == value

    def test_a_path_that_only_starts_like_the_ui_still_needs_the_token(self, monkeypatch):
        monkeypatch.setenv("REFLOWFY_API_TOKEN", TOKEN)
        app = _app()

        @app.get("/uix")
        def uix() -> Any:
            return {}

        assert TestClient(app).get("/uix").status_code == 401

    def test_unset_the_console_built_into_the_package_is_served(self, monkeypatch, ui_dir, caplog):
        monkeypatch.delenv(ui.UI_DIR_ENV, raising=False)
        monkeypatch.setattr(ui, "BUNDLED_UI_DIR", ui_dir)
        monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)
        app = _app()

        with caplog.at_level(logging.INFO, logger="reflowfy.api.ui"):
            assert ui.mount_ui(app) is True
        page = TestClient(app).get("/ui/")
        assert page.status_code == 200 and "Reflowfy" in page.text
        assert "default-src 'self'" in page.headers["content-security-policy"]
        served = [r for r in caplog.records if getattr(r, "event", "") == "ui_served"]
        assert [getattr(r, "ui_source") for r in served] == ["bundled"]

    def test_the_setting_wins_over_the_bundled_console(self, monkeypatch, ui_dir, tmp_path):
        bundled = tmp_path / "bundled"
        bundled.mkdir()
        (bundled / "index.html").write_text("<title>bundled</title>")
        monkeypatch.setattr(ui, "BUNDLED_UI_DIR", bundled)
        monkeypatch.setenv(ui.UI_DIR_ENV, str(ui_dir))
        app = _app()

        assert ui.mount_ui(app) is True
        assert "Reflowfy" in TestClient(app).get("/ui/").text

    @pytest.mark.parametrize("off", ["none", "off", "False", "0"])
    def test_none_turns_the_ui_off_even_when_one_is_bundled(self, monkeypatch, ui_dir, caplog, off):
        monkeypatch.setattr(ui, "BUNDLED_UI_DIR", ui_dir)
        monkeypatch.setenv(ui.UI_DIR_ENV, off)
        monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)
        app = _app()

        with caplog.at_level(logging.INFO, logger="reflowfy.api.ui"):
            assert ui.mount_ui(app) is False
        assert TestClient(app).get("/ui/").status_code == 404
        reasons = [getattr(r, "reason", "") for r in caplog.records]
        assert reasons == ["disabled"]

    def test_a_package_built_without_the_console_has_no_ui_and_says_so(
        self, monkeypatch, tmp_path, caplog
    ):
        monkeypatch.delenv(ui.UI_DIR_ENV, raising=False)
        monkeypatch.setattr(ui, "BUNDLED_UI_DIR", tmp_path / "ui_dist")
        monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)
        app = _app()

        with caplog.at_level(logging.INFO, logger="reflowfy.api.ui"):
            assert ui.mount_ui(app) is False
        assert TestClient(app).get("/ui/").status_code == 404
        not_served = [r for r in caplog.records if getattr(r, "event", "") == "ui_not_served"]
        assert [(r.levelno, getattr(r, "reason")) for r in not_served] == [
            (logging.INFO, "not_bundled")
        ]

    def test_the_bundled_console_is_the_folder_the_wheel_ships(self):
        # pyproject.toml's package-data and MANIFEST.in ship reflowfy/ui_dist, which
        # scripts/build_ui.sh fills; mount_ui must look in that same folder.
        root = Path(__file__).resolve().parents[2]
        assert ui.BUNDLED_UI_DIR == root / "reflowfy" / "ui_dist"
        assert '"ui_dist/**/*"' in (root / "pyproject.toml").read_text()
        assert "recursive-include reflowfy/ui_dist *" in (root / "MANIFEST.in").read_text()
        assert "reflowfy/ui_dist" in (root / "scripts" / "build_ui.sh").read_text()

    def test_a_folder_without_a_built_ui_is_logged_and_not_served(
        self, monkeypatch, tmp_path, caplog
    ):
        monkeypatch.setenv(ui.UI_DIR_ENV, str(tmp_path))
        monkeypatch.setattr(logging.getLogger("reflowfy"), "propagate", True)

        with caplog.at_level(logging.WARNING, logger="reflowfy.api.ui"):
            assert ui.mount_ui(_app()) is False
        not_served = [r for r in caplog.records if getattr(r, "event", "") == "ui_not_served"]
        assert [(r.levelno, getattr(r, "reason")) for r in not_served] == [
            (logging.WARNING, "no_index")
        ]


@pytest.fixture
def isolated_registry() -> Iterator[None]:
    saved = dict(pipeline_registry._pipelines)
    pipeline_registry._pipelines.clear()
    try:
        yield
    finally:
        pipeline_registry._pipelines.clear()
        pipeline_registry._pipelines.update(saved)


def _client(monkeypatch) -> TestClient:
    monkeypatch.setattr(api_app, "setup_logging", lambda service_name="api": None)
    monkeypatch.setattr(api_app, "discover_and_load_pipelines", lambda: None)
    monkeypatch.delenv(ui.UI_DIR_ENV, raising=False)
    return TestClient(api_app.create_app())


class TestConfig:
    def test_config_says_the_version_auth_and_kibana(self, monkeypatch):
        monkeypatch.setenv("REFLOWFY_API_TOKEN", TOKEN)
        monkeypatch.setenv("KIBANA_URL", "https://kibana.example")
        client = _client(monkeypatch)

        assert client.get("/config").status_code == 401  # sign-in checks a token with it
        answer = client.get("/config", headers={"Authorization": f"Bearer {TOKEN}"}).json()
        assert answer == {
            "version": __version__,
            "auth": True,
            "kibana_url": "https://kibana.example",
        }

    def test_without_a_token_or_kibana(self, monkeypatch):
        monkeypatch.delenv("REFLOWFY_API_TOKEN", raising=False)
        monkeypatch.delenv("KIBANA_URL", raising=False)

        answer = _client(monkeypatch).get("/config").json()

        assert (answer["auth"], answer["kibana_url"]) == (False, None)


class TestPipelines:
    def test_the_list_says_what_each_pipeline_is_and_hides_credentials(
        self, monkeypatch, isolated_registry
    ):
        class _Pull(AbstractPipeline[RuntimeParams]):
            """A docstring is not the description: Swagger shows the attribute."""

            name = "ui_gateway_pull"
            description = "Copies orders to the warehouse"
            schedules = [
                ScheduledRun(
                    name="nightly", cron="0 2 * * *", params={"api_key": "sk-1", "day": "x"}
                )
            ]

            def define_source(self, runtime_params: Any) -> Any:
                return []

            def define_transformations(self, records: Any, runtime_params: Any) -> Any:
                return []

            def define_destination(self, records: Any, runtime_params: Any) -> Any:
                return None

        class _Push(PushPipeline[RuntimeParams]):
            name = "ui_gateway_push"
            records_per_job = 25

            def define_transformations(self, records: Any, runtime_params: Any) -> Any:
                return []

            def define_destination(self, records: Any, runtime_params: Any) -> Any:
                return None

        registered = pipeline_registry.get("ui_gateway_pull")
        assert registered is not None
        registered.config = {"url": "postgresql://app:hunter2@db/orders", "password": "hunter2"}

        with _client(monkeypatch) as client:
            listed = {p["name"]: p for p in client.get("/pipelines").json()["pipelines"]}

        pull, push = listed["ui_gateway_pull"], listed["ui_gateway_push"]
        assert (pull["kind"], push["kind"]) == ("pull", "push")
        assert push["records_per_job"] == 25
        assert pull["description"] == "Copies orders to the warehouse"
        assert push["description"] is None  # unset
        assert "hunter2" not in str(pull)
        assert pull["config"]["password"] == REDACTED
        assert pull["schedules"] == [
            {"name": "nightly", "cron": "0 2 * * *", "params": {"api_key": REDACTED, "day": "x"}}
        ]
        assert pull["run_path"] == "/pipelines/ui_gateway_pull/run"
