"""The arrow-key picker (`reflowfy/cli/select.py`), without a terminal."""

import io

import typer
import pytest
from rich.console import Console

from reflowfy.cli import select as sel
from reflowfy.cli.select import UNSET, State, render, select, step

UP, DOWN, ENTER = "\x1b[A", "\x1b[B", "\r"
WIN_UP, WIN_DOWN = "\xe0H", "\xe0P"


class TestStep:
    @pytest.mark.parametrize("up, down", [(UP, DOWN), (WIN_UP, WIN_DOWN), ("k", "j")])
    def test_moves_and_stops_at_the_ends(self, up, down):
        state = State(index=0, count=3)
        assert step(state, up).index == 0
        state = step(step(state, down), down)
        assert state.index == 2
        assert step(state, down).index == 2
        assert step(state, up).index == 1

    def test_home_end_and_digits(self):
        state = State(index=1, count=3)
        assert step(state, "\x1b[F").index == 2
        assert step(state, "\x1b[H").index == 0
        assert step(state, "3").index == 2
        assert step(state, "9").index == 1  # no row 9: ignored
        assert step(state, "0").index == 1

    @pytest.mark.parametrize("key", ["\r", "\n"])
    def test_enter_picks(self, key):
        assert step(State(index=1, count=2), key) == State(index=1, count=2, done=True)

    @pytest.mark.parametrize("key", ["\x1b", "\x03", "\x04"])
    def test_escape_and_ctrl_c_cancel(self, key):
        assert step(State(index=0, count=2), key).cancelled

    def test_other_keys_do_nothing(self):
        state = State(index=1, count=3)
        assert step(state, "x") == state


class TestSplitKeys:
    def test_a_chunk_is_split_into_keys(self):
        assert sel.split_keys("\x1b[B\x1b[B\r") == [DOWN, DOWN, ENTER]
        assert sel.split_keys("\x1bOA\x1b[1~jk2") == ["\x1bOA", "\x1b[1~", "j", "k", "2"]
        assert sel.split_keys("\xe0P\xe0H\r") == [WIN_DOWN, WIN_UP, ENTER]

    def test_a_lone_escape_is_one_key(self):
        assert sel.split_keys("\x1b") == ["\x1b"]


class TestRender:
    def test_cursor_default_and_unset_rows(self):
        text = render([UNSET, "dev", "prod"], State(index=2, count=3), default="dev").plain
        lines = text.splitlines()
        assert lines[0].strip() == "(leave unset)"
        assert lines[1].strip() == "dev (default)"
        assert lines[2].strip() == "❯ prod"
        assert "Enter picks" in lines[3]

    def test_non_strings_are_shown_as_repr(self):
        text = render([1, True, "a[b]"], State(index=0, count=3)).plain
        assert "❯ 1" in text and "True" in text and "a[b]" in text


def _pick(keys, options, **kwargs):
    pressed = iter(keys)
    out = Console(file=io.StringIO(), force_terminal=False)
    return select("env", options, console=out, getchar=lambda: next(pressed), **kwargs)


class TestSelect:
    def test_returns_the_row_under_the_cursor(self):
        assert _pick([DOWN, DOWN, ENTER], ["dev", "staging", "prod"]) == "prod"

    def test_keys_arriving_together(self):
        assert _pick(["\x1b[B\x1b[B\r"], ["dev", "staging", "prod"]) == "prod"
        # Keys after Enter in the same chunk are not used.
        assert _pick(["\r\x1b[B"], ["dev", "staging"]) == "dev"

    def test_starts_on_the_default(self):
        assert _pick([ENTER], ["dev", "staging", "prod"], default="staging") == "staging"
        assert _pick([DOWN, ENTER], ["dev", "staging", "prod"], default="staging") == "prod"

    def test_values_keep_their_type(self):
        assert _pick([DOWN, ENTER], [1, 2, 3]) == 2
        assert _pick([ENTER], [True, False]) is True

    def test_leave_unset_is_the_first_row(self):
        assert _pick([ENTER], ["dev", "prod"], allow_unset=True) is UNSET
        assert _pick([DOWN, ENTER], ["dev", "prod"], allow_unset=True) == "dev"

    @pytest.mark.parametrize("keys", [["\x1b"], [DOWN, "\x03"]])
    def test_cancel_aborts(self, keys):
        with pytest.raises(typer.Abort):
            _pick(keys, ["dev", "prod"])

    def test_cancel_raises_the_abort_of_typers_own_click(self, monkeypatch):
        """typer 0.29+ vendors click, so its Abort is a different class from the click
        package's and only its own is caught by its CLI. The locked typer 0.24 re-exports
        click's, so stand in for the vendored one with a class of its own."""

        class VendoredAbort(Exception):
            pass

        monkeypatch.setattr(typer, "Abort", VendoredAbort)
        with pytest.raises(VendoredAbort):
            _pick(["\x1b"], ["dev", "prod"])

    def test_a_keyboard_interrupt_while_reading_aborts(self):
        def interrupted() -> str:
            raise KeyboardInterrupt

        with pytest.raises(typer.Abort):
            select("env", ["a"], console=Console(file=io.StringIO()), getchar=interrupted)


class TestInteractive:
    def _ttys(self, monkeypatch, stdin, stdout):
        monkeypatch.setattr(sel.sys.stdin, "isatty", lambda: stdin, raising=False)
        monkeypatch.setattr(sel.sys.stdout, "isatty", lambda: stdout, raising=False)

    def test_needs_both_ends_to_be_a_terminal(self, monkeypatch):
        monkeypatch.delenv(sel.NO_MENU_ENV, raising=False)
        self._ttys(monkeypatch, True, True)
        assert sel.interactive()
        self._ttys(monkeypatch, False, True)
        assert not sel.interactive()
        self._ttys(monkeypatch, True, False)
        assert not sel.interactive()

    @pytest.mark.parametrize(
        "value, shown", [("1", False), ("yes", False), ("0", True), ("", True)]
    )
    def test_no_menu_env(self, monkeypatch, value, shown):
        self._ttys(monkeypatch, True, True)
        monkeypatch.setenv(sel.NO_MENU_ENV, value)
        assert sel.interactive() is shown
