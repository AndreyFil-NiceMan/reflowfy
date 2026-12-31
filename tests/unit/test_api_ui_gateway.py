"""What the API gives the web UI: its files at /ui (api/ui.py), GET /config, and a GET
/pipelines that says what each pipeline is without handing out credentials."""

import gzip
import logging
import os
import threading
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


SCRIPT = b"console.log('a line of the console');\n" * 500


class TestCompressingTheUi:
    """The console is 1.3 MB of script and style, and a cluster often has no proxy in front of
    the API that would compress it."""

    @pytest.fixture
    def client(self, monkeypatch, ui_dir) -> TestClient:
        (ui_dir / "assets" / "app.js").write_bytes(SCRIPT)
        monkeypatch.setenv(ui.UI_DIR_ENV, str(ui_dir))
        app = _app()
        assert ui.mount_ui(app) is True
        # httpx asks for gzip by itself; each test says what it sends.
        return TestClient(app, headers={"Accept-Encoding": "identity"})

    @staticmethod
    def _bytes_sent(client: TestClient, path: str, **headers: str) -> bytes:
        with client.stream("GET", path, headers=headers) as answer:
            return b"".join(answer.iter_raw())

    @pytest.mark.parametrize(
        "accept", ["gzip", "gzip, deflate, br, zstd", "br;q=1.0, GZIP;q=0.5", "*"]
    )
    def test_a_script_goes_out_gzipped_to_a_browser_that_takes_it(self, client, accept):
        answer = client.get("/ui/assets/app.js", headers={"Accept-Encoding": accept})
        sent = self._bytes_sent(client, "/ui/assets/app.js", **{"Accept-Encoding": accept})

        assert answer.status_code == 200
        assert answer.headers["content-encoding"] == "gzip"
        assert gzip.decompress(sent) == answer.content == SCRIPT
        assert len(sent) == int(answer.headers["content-length"]) < len(SCRIPT) / 10
        assert answer.headers["vary"] == "Accept-Encoding"
        assert answer.headers["cache-control"] == ui.CACHE_FOR_GOOD
        assert "accept-ranges" not in answer.headers
        for name, value in ui.UI_HEADERS.items():
            assert answer.headers[name] == value

    @pytest.mark.parametrize(
        "name, gzipped",
        [
            ("index.html", True),
            ("app.css", True),
            ("theme.js", True),
            ("logo.svg", True),
            ("data.json", True),
            ("font.woff2", False),
            ("logo.png", False),
        ],
    )
    def test_only_text_is_gzipped(self, client, ui_dir, name, gzipped):
        (ui_dir / name).write_bytes(SCRIPT)
        answer = client.get(f"/ui/{name}", headers={"Accept-Encoding": "gzip"})

        assert answer.content == SCRIPT
        assert answer.headers.get("content-encoding") == ("gzip" if gzipped else None)
        assert answer.headers.get("vary") == ("Accept-Encoding" if gzipped else None)

    @pytest.mark.parametrize(
        "accept", ["", "identity", "br", "gzip;q=0", "gzip; q=0.000, *", "*;q=0"]
    )
    def test_one_that_does_not_take_it_gets_the_file_as_it_is(self, client, accept):
        answer = client.get("/ui/assets/app.js", headers={"Accept-Encoding": accept})

        assert answer.content == SCRIPT
        assert "content-encoding" not in answer.headers
        assert int(answer.headers["content-length"]) == len(SCRIPT)
        # A cache in between must not hand this copy to the others, nor theirs to this one.
        assert answer.headers["vary"] == "Accept-Encoding"

    def test_no_accept_encoding_at_all_gets_the_file_as_it_is(self, client):
        del client.headers["accept-encoding"]
        request = client.build_request("GET", "/ui/assets/app.js")
        assert "accept-encoding" not in request.headers

        answer = client.send(request)

        assert "content-encoding" not in answer.headers
        assert answer.content == SCRIPT

    def test_the_two_copies_have_their_own_tag_and_each_is_answered_304(self, client):
        plain = client.get("/ui/", headers={"Accept-Encoding": "identity"})
        gzipped = client.get("/ui/", headers={"Accept-Encoding": "gzip"})
        assert gzipped.headers["etag"] == f"W/{plain.headers['etag']}"

        for accept, first in (("identity", plain), ("gzip", gzipped)):
            again = client.get(
                "/ui/",
                headers={"Accept-Encoding": accept, "If-None-Match": first.headers["etag"]},
            )
            assert (again.status_code, again.content) == (304, b"")
            for name in ("etag", "vary", "cache-control"):
                assert again.headers[name] == first.headers[name]
            assert "content-encoding" not in again.headers

    def test_a_head_says_what_the_get_would(self, client):
        gzip_please = {"Accept-Encoding": "gzip"}
        got = client.get("/ui/assets/app.js", headers=gzip_please)
        head = client.head("/ui/assets/app.js", headers=gzip_please)

        assert (head.status_code, head.content) == (200, b"")
        assert head.headers["content-encoding"] == "gzip"
        assert head.headers == got.headers

    def test_a_range_is_of_the_file_as_it_is(self, client):
        part = client.get(
            "/ui/assets/app.js", headers={"Accept-Encoding": "gzip", "Range": "bytes=8-19"}
        )

        assert (part.status_code, part.content) == (206, SCRIPT[8:20])
        assert "content-encoding" not in part.headers
        assert part.headers["content-range"] == f"bytes 8-19/{len(SCRIPT)}"
        assert part.headers["vary"] == "Accept-Encoding"

    def test_a_missing_file_is_a_404_as_before(self, client):
        answer = client.get("/ui/assets/gone.js", headers={"Accept-Encoding": "gzip"})

        assert answer.status_code == 404
        assert "content-encoding" not in answer.headers

    def test_a_file_is_compressed_once_and_again_when_it_is_replaced(
        self, client, ui_dir, monkeypatch
    ):
        real, threads = gzip.compress, []

        def compress(*args: Any, **kwargs: Any) -> bytes:
            threads.append(threading.current_thread().name)
            return real(*args, **kwargs)

        monkeypatch.setattr(gzip, "compress", compress)
        gzip_please = {"Accept-Encoding": "gzip"}
        page = ui_dir / "index.html"
        for _ in range(3):
            assert "Reflowfy" in client.get("/ui/", headers=gzip_please).text
        assert len(threads) == 1

        # The console is replaced under a running API by one of the same size and, as files of
        # a reproducible build have, the same modification time.
        before = page.stat()
        page.write_text(page.read_text().replace("Reflowfy", "Upgraded"))
        os.utime(page, ns=(before.st_mtime_ns, before.st_mtime_ns))
        assert "Upgraded" in client.get("/ui/", headers=gzip_please).text
        assert len(threads) == 2
        # Never on the event loop: /events and every other answer wait on it.
        assert all(name.startswith("asyncio_") for name in threads)

    def test_the_apis_own_answers_are_not_compressed(self, client):
        assert (
            "content-encoding"
            not in client.get("/data", headers={"Accept-Encoding": "gzip"}).headers
        )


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
    monkeypatch.setattr(api_app.process, "start", lambda service: None)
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
            {
                "name": "nightly",
                "cron": "0 2 * * *",
                "timezone": "Asia/Jerusalem",
                "params": {"api_key": REDACTED, "day": "x"},
            }
        ]
        assert pull["run_path"] == "/pipelines/ui_gateway_pull/run"
