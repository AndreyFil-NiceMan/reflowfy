"""``scripts/gen_log_events.py``: the events ``docs/logging.md`` lists, from the source."""

import importlib.util
import pathlib
from types import ModuleType
from typing import Any

import pytest

SCRIPT = pathlib.Path(__file__).resolve().parents[2] / "scripts" / "gen_log_events.py"


def _generator() -> ModuleType:
    spec = importlib.util.spec_from_file_location("gen_log_events", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


gen = _generator()


def test_the_documented_events_are_the_ones_the_code_logs() -> None:
    text = gen.OUTPUT.read_text()
    assert gen.BEGIN in text and gen.END in text
    assert text == gen.with_events(
        text, gen.events_by_module(gen.PACKAGE)
    ), "docs/logging.md is out of date: run `uv run python scripts/gen_log_events.py`"


def test_a_name_is_found_however_the_call_gets_it(tmp_path: pathlib.Path) -> None:
    (tmp_path / "base.py").write_text(
        "class Task:\n"
        "    error_event: str = 'task_error'\n"
        "    label = 'x'\n"
        "    def run(self):\n"
        "        log.info('x', extra={'event': self.error_event, 'n': 1})\n"
    )
    (tmp_path / "sub").mkdir()
    (tmp_path / "sub" / "sweep.py").write_text(
        "class Sweep(Task):\n    error_event = 'sweep_error'\n"
    )
    (tmp_path / "say.py").write_text(
        "RENAMES = {'event': 'event.action'}\n"
        "def say(what, event):\n"
        "    log.info(what, extra={'event': event})\n"
        "say('a', 'said_first')\n"
        "say('b', event='said_by_name')\n"
        "log.info('c', extra=merged(extra, {'event': 'said_in_a_call'}))\n"
    )
    (tmp_path / "quiet.py").write_text("log.info('nothing named')\n")
    assert gen.events_by_module(tmp_path) == {
        "base.py": ["task_error"],
        "say.py": ["said_by_name", "said_first", "said_in_a_call"],
        "sub/sweep.py": ["sweep_error"],
    }


def test_a_name_that_cannot_be_read_is_an_error(tmp_path: pathlib.Path) -> None:
    (tmp_path / "odd.py").write_text("log.info('x', extra={'event': 'a' + suffix})\n")
    with pytest.raises(ValueError, match=r"odd.py:1: cannot read"):
        gen.events_by_module(tmp_path)


def test_check_says_whether_the_page_is_current_and_the_text_around_stays(
    tmp_path: pathlib.Path, monkeypatch: Any
) -> None:
    page = tmp_path / "logging.md"
    page.write_text(f"before\n{gen.BEGIN}- old\n{gen.END}after\n")
    monkeypatch.setattr(gen, "OUTPUT", page)
    monkeypatch.setattr(gen, "events_by_module", lambda package: {"a.py": ["one", "two"]})
    assert gen.main(["--check"]) == 1
    assert gen.main([]) == 0
    assert gen.main(["--check"]) == 0
    assert page.read_text() == f"before\n{gen.BEGIN}\n- `a.py`: `one`, `two`\n\n{gen.END}after\n"
