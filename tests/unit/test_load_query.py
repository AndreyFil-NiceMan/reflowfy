"""Unit tests for load_query / load_query_text on both pipeline base classes.

These exercise the queries/ folder resolution (upward search), recursive
by-filename lookup with subfolders, extension-based parsing, and caching.
"""

import sys
import types
from pathlib import Path
from typing import Any

import pytest

from reflowfy.core.abstract_pipeline import AbstractPipeline
from reflowfy.core.push_pipeline import PushPipeline


def _make_pipeline(pipeline_file: Path, name: str, base: type = AbstractPipeline) -> Any:
    """Build a concrete pipeline instance whose defining module lives at
    ``pipeline_file`` (so queries/ resolution walks up from there)."""
    module_name = f"faux_pipeline_{name}"
    module = types.ModuleType(module_name)
    module.__file__ = str(pipeline_file)
    sys.modules[module_name] = module

    class _Pipeline(base):  # type: ignore[misc,valid-type]
        pass

    _Pipeline.name = name
    _Pipeline.__module__ = module_name

    # Provide the abstract method bodies so the class is instantiable.
    _Pipeline.define_source = lambda self, runtime_params: None  # type: ignore[assignment]
    _Pipeline.define_destination = (  # type: ignore[assignment]
        lambda self, records, runtime_params: None
    )
    _Pipeline.define_transformations = (  # type: ignore[assignment]
        lambda self, records, runtime_params: []
    )
    _Pipeline.__abstractmethods__ = frozenset()

    return _Pipeline()


def test_resolves_queries_next_to_pipeline_file(tmp_path: Path) -> None:
    """e2e-style layout: queries/ sits next to the pipeline module file."""
    pkg = tmp_path / "test_pipelines"
    (pkg / "queries").mkdir(parents=True)
    (pkg / "queries" / "events.sql").write_text("SELECT 1")

    pipeline = _make_pipeline(pkg / "my_pipeline.py", "adjacent")

    assert pipeline.load_query("events.sql") == "SELECT 1"


def test_resolves_queries_at_project_root_via_upward_walk(tmp_path: Path) -> None:
    """scaffold-style layout: pipeline in pipelines/, queries/ at project root."""
    (tmp_path / "pipelines").mkdir()
    (tmp_path / "queries").mkdir()
    (tmp_path / "queries" / "events.sql").write_text("SELECT 2")

    pipeline = _make_pipeline(tmp_path / "pipelines" / "my_pipeline.py", "root")

    assert pipeline.load_query("events.sql") == "SELECT 2"


def test_finds_query_in_subfolder_by_filename(tmp_path: Path) -> None:
    """queries/ may be organized into subfolders; lookup is by filename only."""
    (tmp_path / "queries" / "sql").mkdir(parents=True)
    (tmp_path / "queries" / "sql" / "events.sql").write_text("SELECT 3")

    pipeline = _make_pipeline(tmp_path / "pipelines" / "p.py", "subfolder")

    assert pipeline.load_query("events.sql") == "SELECT 3"


def test_ambiguous_filename_raises(tmp_path: Path) -> None:
    """Same filename in two subfolders is an error, not a silent guess."""
    (tmp_path / "queries" / "a").mkdir(parents=True)
    (tmp_path / "queries" / "b").mkdir(parents=True)
    (tmp_path / "queries" / "a" / "events.sql").write_text("SELECT a")
    (tmp_path / "queries" / "b" / "events.sql").write_text("SELECT b")

    pipeline = _make_pipeline(tmp_path / "pipelines" / "p.py", "ambiguous")

    with pytest.raises(ValueError) as exc:
        pipeline.load_query("events.sql")
    msg = str(exc.value)
    assert "a/events.sql" in msg
    assert "b/events.sql" in msg


def test_missing_query_raises_filenotfound(tmp_path: Path) -> None:
    (tmp_path / "queries").mkdir()

    pipeline = _make_pipeline(tmp_path / "pipelines" / "p.py", "missing")

    with pytest.raises(FileNotFoundError) as exc:
        pipeline.load_query("nope.sql")
    assert "nope.sql" in str(exc.value)
    assert "queries" in str(exc.value)


def test_json_is_parsed_to_dict(tmp_path: Path) -> None:
    (tmp_path / "queries").mkdir()
    (tmp_path / "queries" / "q.json").write_text('{"range": {"ts": {"gte": "now-1d"}}}')

    pipeline = _make_pipeline(tmp_path / "pipelines" / "p.py", "json")

    result = pipeline.load_query("q.json")
    assert result == {"range": {"ts": {"gte": "now-1d"}}}


def test_sql_returns_raw_string(tmp_path: Path) -> None:
    (tmp_path / "queries").mkdir()
    (tmp_path / "queries" / "q.sql").write_text("SELECT * FROM t")

    pipeline = _make_pipeline(tmp_path / "pipelines" / "p.py", "sqltext")

    result = pipeline.load_query("q.sql")
    assert isinstance(result, str)
    assert result == "SELECT * FROM t"


def test_load_query_text_bypasses_json_parsing(tmp_path: Path) -> None:
    (tmp_path / "queries").mkdir()
    (tmp_path / "queries" / "q.json").write_text('{"a": 1}')

    pipeline = _make_pipeline(tmp_path / "pipelines" / "p.py", "rawtext")

    result = pipeline.load_query_text("q.json")
    assert isinstance(result, str)
    assert result == '{"a": 1}'


def test_result_is_cached_and_file_read_once(tmp_path: Path) -> None:
    (tmp_path / "queries").mkdir()
    query_file = tmp_path / "queries" / "q.sql"
    query_file.write_text("SELECT original")

    pipeline = _make_pipeline(tmp_path / "pipelines" / "p.py", "cache")

    first = pipeline.load_query("q.sql")
    # Mutate the file on disk; a cached loader must not observe the change.
    query_file.write_text("SELECT changed")
    second = pipeline.load_query("q.sql")

    assert first == "SELECT original"
    assert second == "SELECT original"


# ============================================================================
# PushPipeline gets the same loader (shared QueryLoaderMixin)
# ============================================================================


def test_push_pipeline_loads_query_from_queries_folder(tmp_path: Path) -> None:
    (tmp_path / "queries").mkdir()
    (tmp_path / "queries" / "by_id.sql").write_text("SELECT * FROM t WHERE id = {{ order_id }}")

    pipeline = _make_pipeline(tmp_path / "pipelines" / "p.py", "push_sql", base=PushPipeline)

    assert pipeline.load_query("by_id.sql") == "SELECT * FROM t WHERE id = {{ order_id }}"


def test_push_pipeline_parses_json_and_raw_text(tmp_path: Path) -> None:
    (tmp_path / "queries").mkdir()
    (tmp_path / "queries" / "q.json").write_text('{"term": {"id": 1}}')

    pipeline = _make_pipeline(tmp_path / "pipelines" / "p.py", "push_json", base=PushPipeline)

    assert pipeline.load_query("q.json") == {"term": {"id": 1}}
    assert pipeline.load_query_text("q.json") == '{"term": {"id": 1}}'


def test_push_pipeline_missing_query_raises(tmp_path: Path) -> None:
    (tmp_path / "queries").mkdir()

    pipeline = _make_pipeline(tmp_path / "pipelines" / "p.py", "push_missing", base=PushPipeline)

    with pytest.raises(FileNotFoundError):
        pipeline.load_query("nope.sql")


def test_transformation_loads_query_relative_to_its_own_module(tmp_path: Path) -> None:
    """A class-based transformation resolves queries/ from its own module file."""
    (tmp_path / "transformations").mkdir()
    (tmp_path / "queries").mkdir()
    (tmp_path / "queries" / "enrich.sql").write_text("SELECT 3")

    module_name = "faux_transformation_module"
    module = types.ModuleType(module_name)
    module.__file__ = str(tmp_path / "transformations" / "t.py")
    sys.modules[module_name] = module

    from reflowfy.transformations.base import BaseTransformation

    class _T(BaseTransformation):
        name = "faux_query_transform"

        def apply(self, records: Any, runtime_params: Any) -> Any:
            return records

    _T.__module__ = module_name

    assert _T().load_query("enrich.sql") == "SELECT 3"


def test_module_level_load_query_uses_cwd(tmp_path: Path, monkeypatch: Any) -> None:
    """`from reflowfy import load_query` works with no pipeline/transformation self."""
    (tmp_path / "queries").mkdir()
    (tmp_path / "queries" / "global.json").write_text('{"a": 1}')
    monkeypatch.chdir(tmp_path)

    from reflowfy import load_query, load_query_text

    assert load_query("global.json") == {"a": 1}
    assert load_query_text("global.json") == '{"a": 1}'


def _call_from(path: Path, name: str, *args: Any) -> Any:
    """Call the module-level ``name`` from a file at ``path``, as a project's module does."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"from reflowfy import {name}\n\ndef call(*args):\n    return {name}(*args)\n")
    scope: Any = {"__file__": str(path)}
    exec(compile(path.read_text(), str(path), "exec"), scope)
    return scope["call"](*args)


def test_module_level_load_query_finds_the_projects_src_queries(
    tmp_path: Path, monkeypatch: Any
) -> None:
    """The scaffold's layout: run from the project folder, the queries are in src/queries."""
    queries = tmp_path / "src" / "queries" / "sub"
    queries.mkdir(parents=True)
    (queries / "customer.json").write_text('{"a": "{{ id }}"}')
    monkeypatch.chdir(tmp_path)
    step = tmp_path / "src" / "transformations" / "add_customer.py"

    assert _call_from(step, "load_query", "customer.json") == {"a": "{{ id }}"}
    assert _call_from(step, "load_query_text", "customer.json") == '{"a": "{{ id }}"}'
    # A helper outside the project (an installed package) finds them too.
    helper = tmp_path.parent / f"{tmp_path.name}-installed" / "helper.py"
    assert _call_from(helper, "load_query", "customer.json") == {"a": "{{ id }}"}


def test_module_level_load_query_still_reads_the_current_folder(
    tmp_path: Path, monkeypatch: Any
) -> None:
    """A queries/ folder above the caller without the file does not hide <cwd>/queries."""
    (tmp_path / "src" / "queries").mkdir(parents=True)
    (tmp_path / "queries").mkdir()
    (tmp_path / "queries" / "q.sql").write_text("SELECT 1")
    monkeypatch.chdir(tmp_path)
    step = tmp_path / "src" / "transformations" / "t.py"

    assert _call_from(step, "load_query", "q.sql") == "SELECT 1"
    with pytest.raises(FileNotFoundError, match="src/queries"):
        _call_from(step, "load_query", "missing.sql")


def test_module_level_load_query_with_no_folder_anywhere(tmp_path: Path, monkeypatch: Any) -> None:
    monkeypatch.chdir(tmp_path)
    with pytest.raises(FileNotFoundError, match="missing.sql"):
        _call_from(tmp_path / "t.py", "load_query", "missing.sql")
