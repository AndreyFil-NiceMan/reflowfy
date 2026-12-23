"""Unit tests for recursive component discovery."""

import sys
import textwrap
from pathlib import Path

import pytest

from reflowfy.core import pipeline_discovery
from reflowfy.core.pipeline_discovery import _scan_directory, discover_and_load_pipelines


def _write(path: Path, body: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(textwrap.dedent(body))


@pytest.fixture
def project_on_path(tmp_path, monkeypatch):
    """Put a throwaway project dir on sys.path and clean up imported modules."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.syspath_prepend(str(tmp_path))
    # A broken file is remembered process-wide: `reflowfy test` in a later test refused.
    monkeypatch.setattr(pipeline_discovery, "_load_failures", {})
    # Drop any pre-cached copies of the component package roots (e.g. the test
    # suite's own ``tests/unit/sources`` package, which pytest imports as
    # ``sources``) so _scan_directory resolves fresh against tmp_path.
    _component_roots = ("pipelines", "sources", "transformations", "destinations")
    for name in list(sys.modules):
        if name in _component_roots or name.startswith(tuple(r + "." for r in _component_roots)):
            sys.modules.pop(name, None)
    before = set(sys.modules)
    yield tmp_path
    # Drop anything imported during the test so repeated runs stay isolated.
    for name in set(sys.modules) - before:
        sys.modules.pop(name, None)


def test_scans_top_level_modules(project_on_path):
    pkg = project_on_path / "pipelines"
    _write(pkg / "__init__.py", "")
    _write(pkg / "flat.py", "LOADED = True\n")

    count = _scan_directory("pipelines", "pipeline")

    assert count == 1
    assert sys.modules["pipelines.flat"].LOADED is True


def test_scans_nested_modules_with_init(project_on_path):
    pkg = project_on_path / "pipelines"
    _write(pkg / "__init__.py", "")
    _write(pkg / "group_a" / "__init__.py", "")
    _write(pkg / "group_a" / "sub" / "__init__.py", "")
    _write(pkg / "group_a" / "sub" / "deep.py", "LOADED = True\n")

    count = _scan_directory("pipelines", "pipeline")

    assert count == 1
    assert sys.modules["pipelines.group_a.sub.deep"].LOADED is True


def test_scans_nested_modules_without_init(project_on_path):
    """Nested dirs without __init__.py still load via namespace packages."""
    pkg = project_on_path / "pipelines"
    _write(pkg / "__init__.py", "")
    # No __init__.py in the intermediate directories.
    _write(pkg / "group_b" / "deep.py", "LOADED = True\n")

    count = _scan_directory("pipelines", "pipeline")

    assert count == 1
    assert sys.modules["pipelines.group_b.deep"].LOADED is True


def test_skips_init_and_pycache(project_on_path):
    pkg = project_on_path / "transformations"
    _write(pkg / "__init__.py", "")
    _write(pkg / "real.py", "LOADED = True\n")
    _write(pkg / "__pycache__" / "junk.py", "raise RuntimeError('should not import')\n")

    count = _scan_directory("transformations", "transformation")

    assert count == 1


def test_one_broken_module_does_not_abort_others(project_on_path):
    pkg = project_on_path / "sources"
    _write(pkg / "__init__.py", "")
    _write(pkg / "broken.py", "raise ImportError('boom')\n")
    _write(pkg / "good" / "ok.py", "LOADED = True\n")

    count = _scan_directory("sources", "source")

    assert count == 1
    assert sys.modules["sources.good.ok"].LOADED is True


def test_missing_package_returns_zero(project_on_path):
    assert _scan_directory("does_not_exist", "pipeline") == 0


def test_module_name_defaults_to_env(project_on_path, monkeypatch):
    """discover_and_load_pipelines() with no arg resolves PIPELINE_MODULE."""
    pkg = project_on_path / "my_pipes"
    _write(pkg / "__init__.py", "")
    _write(pkg / "p.py", "LOADED = True\n")

    monkeypatch.setenv("PIPELINE_MODULE", "my_pipes")
    assert discover_and_load_pipelines() >= 1
    assert sys.modules["my_pipes.p"].LOADED is True


# --- load failures are kept, not only logged -------------------------------------


@pytest.fixture
def fresh_failures(monkeypatch):
    """``_load_failures`` is process-wide: start each test with none."""
    from reflowfy.core import pipeline_discovery

    failures = {}
    monkeypatch.setattr(pipeline_discovery, "_load_failures", failures)
    return failures


def test_a_file_that_fails_to_import_is_recorded_with_its_error(project_on_path, fresh_failures):
    from reflowfy.core.pipeline_discovery import load_failures

    pkg = project_on_path / "pipelines"
    _write(pkg / "__init__.py", "")
    _write(pkg / "broken.py", "raise ImportError('no module named nowhere')\n")
    _write(pkg / "ok.py", "LOADED = True\n")

    assert _scan_directory("pipelines", "pipeline") == 1

    failures = load_failures()
    assert list(failures) == [str(pkg / "broken.py")]
    assert failures[str(pkg / "broken.py")] == "ImportError: no module named nowhere (line 1)"
    # A copy: changing it does not change what discovery recorded.
    failures.clear()
    assert len(load_failures()) == 1


def test_a_file_fixed_before_the_next_scan_is_no_longer_a_failure(project_on_path, fresh_failures):
    from reflowfy.core.pipeline_discovery import load_failures

    pkg = project_on_path / "pipelines"
    _write(pkg / "__init__.py", "")
    _write(pkg / "flaky.py", "def broken(:\n")  # a SyntaxError
    _scan_directory("pipelines", "pipeline")
    assert load_failures()[str(pkg / "flaky.py")].startswith("SyntaxError: ")

    _write(pkg / "flaky.py", "FIXED_AND_NOW_LOADING = True\n")
    assert _scan_directory("pipelines", "pipeline") == 1
    assert load_failures() == {}


def test_discovery_done_counts_the_files_that_failed(project_on_path, fresh_failures, caplog):
    import logging

    for component in ("sources", "destinations", "transformations"):
        _write(project_on_path / component / "__init__.py", "")
    pkg = project_on_path / "pipes_with_one_broken"
    _write(pkg / "__init__.py", "")
    _write(pkg / "good.py", "LOADED = True\n")
    _write(pkg / "bad.py", "raise RuntimeError('boom at import')\n")

    with caplog.at_level(logging.INFO):
        assert discover_and_load_pipelines("pipes_with_one_broken") == 1

    (done,) = [r for r in caplog.records if getattr(r, "event", "") == "discovery_done"]
    assert done.components_loaded == 1
    assert done.components_failed == 1
    assert done.getMessage() == "Loaded 1 component file(s) total, 1 failed to load"
    assert not [r for r in caplog.records if getattr(r, "event", "") == "discovery_empty"]


def test_only_failures_is_not_an_empty_project(project_on_path, fresh_failures, caplog):
    import logging

    for component in ("sources", "destinations", "transformations"):
        _write(project_on_path / component / "__init__.py", "")
    pkg = project_on_path / "pipes_all_broken"
    _write(pkg / "__init__.py", "")
    _write(pkg / "bad.py", "raise RuntimeError('boom at import')\n")

    with caplog.at_level(logging.INFO):
        assert discover_and_load_pipelines("pipes_all_broken") == 0

    events = [getattr(r, "event", "") for r in caplog.records]
    assert "discovery_empty" not in events
    (done,) = [r for r in caplog.records if getattr(r, "event", "") == "discovery_done"]
    assert (done.components_loaded, done.components_failed) == (0, 1)


def test_a_clean_discovery_logs_no_failed_count_in_its_message(
    project_on_path, fresh_failures, caplog
):
    import logging

    for component in ("sources", "destinations", "transformations"):
        _write(project_on_path / component / "__init__.py", "")
    pkg = project_on_path / "pipes_all_good"
    _write(pkg / "__init__.py", "")
    _write(pkg / "good.py", "LOADED = True\n")

    with caplog.at_level(logging.INFO):
        discover_and_load_pipelines("pipes_all_good")

    (done,) = [r for r in caplog.records if getattr(r, "event", "") == "discovery_done"]
    assert done.components_failed == 0
    assert done.getMessage() == "Loaded 1 component file(s) total"
