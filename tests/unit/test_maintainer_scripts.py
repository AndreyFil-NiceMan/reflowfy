"""The image builder, the e2e runner's arguments and two benchmarks, without Docker."""

import asyncio
import shutil
import subprocess
import time
from pathlib import Path
from typing import Any, Dict, List, Tuple

import httpx
import pytest

from scripts import bench_breaking_points, bench_record_rate

SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"


def _run(tmp_path: Path, *command: str, **env: str) -> "subprocess.CompletedProcess[str]":
    """Run a copy of a script whose docker only writes down what it was asked."""
    (tmp_path / "scripts").mkdir()
    (tmp_path / "bin").mkdir()
    for name in (command[0], "e2e_lib.sh"):
        shutil.copy(SCRIPTS / name, tmp_path / "scripts" / name)
    for name, body in (("docker", f'echo "$@" >> {tmp_path}/docker.log'), ("uv", "exit 1")):
        stub = tmp_path / "bin" / name
        stub.write_text(f"#!/bin/bash\n{body}\n")
        stub.chmod(0o755)
    return subprocess.run(
        ["bash", str(tmp_path / "scripts" / command[0]), *command[1:]],
        env={"PATH": f"{tmp_path}/bin:/usr/bin:/bin", "HOME": str(tmp_path), **env},
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=60,
    )


def _docker_calls(tmp_path: Path) -> str:
    log = tmp_path / "docker.log"
    return log.read_text() if log.exists() else ""


def test_a_mistyped_no_push_does_not_push(tmp_path: Path) -> None:
    done = _run(tmp_path, "build_base_image.sh", "--nopush", REFLOWFY_VERSION="1.0")
    assert done.returncode == 2 and "--nopush" in done.stderr
    assert _docker_calls(tmp_path) == ""


@pytest.mark.parametrize(
    "image, repository",
    [
        ("localhost:5000/reflowfy-base", "localhost:5000/reflowfy-base"),
        ("localhost:5000/team/reflowfy-base:old", "localhost:5000/team/reflowfy-base"),
        ("reflowfy-base:latest", "reflowfy-base"),
    ],
)
def test_only_a_tag_is_cut_off_the_image_name(tmp_path: Path, image: str, repository: str) -> None:
    done = _run(tmp_path, "build_base_image.sh", REFLOWFY_VERSION="1.0", REFLOWFY_BASE_IMAGE=image)
    assert done.returncode == 0, done.stderr
    assert _docker_calls(tmp_path).splitlines()[1:] == [
        f"push {repository}:1.0",
        f"push {repository}:latest",
    ]


def test_the_callers_settings_win_over_dotenv(tmp_path: Path) -> None:
    (tmp_path / ".env").write_text(
        'REFLOWFY_VERSION=""\nREFLOWFY_BASE_IMAGE=from-dotenv\nPYTHON_IMAGE=python:dotenv\n'
    )
    done = _run(tmp_path, "build_base_image.sh", "--no-push", REFLOWFY_VERSION="1.0.1")
    assert done.returncode == 0, done.stderr
    build = _docker_calls(tmp_path)
    assert "REFLOWFY_VERSION=1.0.1 " in build
    assert "PYTHON_IMAGE=python:dotenv " in build and "-t from-dotenv:1.0.1 " in build


@pytest.mark.parametrize("arguments", [["source"], ["--no-dokcer"], ["--test-file"]])
def test_the_e2e_runner_refuses_what_it_does_not_know(tmp_path: Path, arguments: List[str]) -> None:
    done = _run(tmp_path, "run_e2e_tests.sh", *arguments)
    assert done.returncode == 2 and arguments[0] in done.stdout
    assert _docker_calls(tmp_path) == ""


def test_an_e2e_run_waits_for_one_in_another_checkout(tmp_path: Path) -> None:
    """Two checkouts share the container names, so the second must not start on the first."""

    def start(checkout: str) -> "subprocess.Popen[bytes]":
        scripts = tmp_path / checkout / "scripts"
        scripts.mkdir(parents=True)
        for name in ("e2e_dev.sh", "e2e_lib.sh"):
            shutil.copy(SCRIPTS / name, scripts / name)
        # `down` with a workspace calls docker; the stub stays in it until `go` exists.
        (tmp_path / checkout / "e2e_workspace").mkdir()
        (tmp_path / checkout / "e2e_workspace" / "docker-compose.yml").touch()
        with (tmp_path / f"{checkout}.log").open("w") as log:
            return subprocess.Popen(
                ["bash", str(scripts / "e2e_dev.sh"), "down"],
                env={"PATH": f"{tmp_path}/bin:/usr/bin:/bin", "HOME": str(tmp_path)},
                stdout=log,
                stderr=subprocess.STDOUT,
            )

    def said(checkout: str) -> str:
        return (tmp_path / f"{checkout}.log").read_text()

    (tmp_path / "bin").mkdir()
    docker = tmp_path / "bin" / "docker"
    docker.write_text(f"""#!/bin/bash
echo "$PWD" >> {tmp_path}/docker.log
until [ -e {tmp_path}/go ]; do sleep 0.02; done
""")
    docker.chmod(0o755)

    first = start("first")
    second = None
    try:
        while not _docker_calls(tmp_path):
            assert first.poll() is None, said("first")
            time.sleep(0.02)
        second = start("second")
        # It says something, or (the bug) goes on to docker.
        while not said("second") and str(tmp_path / "second") not in _docker_calls(tmp_path):
            assert second.poll() is None
            time.sleep(0.02)
        assert str(tmp_path / "second") not in _docker_calls(tmp_path)
        assert "waiting for: e2e_dev.sh" in said("second")
        assert str(tmp_path / "first") in said("second")
    finally:
        (tmp_path / "go").touch()
        for run in filter(None, (first, second)):
            run.wait(timeout=60)
    assert second.returncode == 0
    assert str(tmp_path / "second") in _docker_calls(tmp_path)


def test_the_burst_check_ends_when_its_run_fails(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    client = httpx.AsyncClient
    manager = httpx.MockTransport(lambda request: httpx.Response(200, json={"state": "failed"}))
    monkeypatch.setattr(
        bench_breaking_points.httpx,
        "AsyncClient",
        lambda **options: client(base_url=options["base_url"], transport=manager),
    )
    monkeypatch.setattr("sys.argv", ["bench", "--only", "burst"])

    async def main() -> None:
        await asyncio.wait_for(bench_breaking_points.main(), timeout=10)

    asyncio.run(main())
    assert '"state": "failed"' in capsys.readouterr().out


class _FanOutBench:
    """A stack where only the channels in ``serves`` receive their records."""

    def __init__(self, *serves: str) -> None:
        self.serves = serves

    def reset(self, channel: str) -> None: ...

    def run(self, pipeline: str, params: Dict[str, Any], **body: Any) -> str:
        return "run"

    def wait(self, execution_id: str, timeout: float) -> Dict[str, Any]:
        return {"state": "completed"}

    def jobs(self, execution_id: str) -> List[Dict[str, Any]]:
        return []

    def arrivals(self, channel: str) -> List[Tuple[float, int, Any]]:
        if ("b" if channel.endswith("-b") else "a") not in self.serves:
            return []
        return [(i / 5, 1, [i + 1]) for i in range(100)]


@pytest.mark.parametrize(
    "serves, missing, problems", [(("a", "b"), 0, []), (("a",), 100, ["100 missing"])]
)
def test_a_fan_out_that_lost_a_destination_says_so(
    serves: Tuple[str, ...], missing: int, problems: List[str]
) -> None:
    scenario = bench_record_rate.Scenario("fan_out", 600, 100, shape="fan_out", channels=("", "-b"))
    bench: Any = _FanOutBench(*serves)
    result = bench_record_rate.run_scenario(bench, scenario, min_fraction=0.1)
    assert (result["missing"], result["duplicates"]) == (missing, 0)
    assert result["problems"] == problems and result["ok"] is not bool(problems)
