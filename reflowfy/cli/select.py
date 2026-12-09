"""An arrow-key picker for the CLI's prompts: ↑/↓ (or k/j) move, Enter picks.

Built on what the CLI already has: ``click.getchar`` reads one key (arrow keys
included, on POSIX and Windows) and Rich's ``Live`` redraws the list in place.
``step`` and ``render`` are pure, so the behaviour is tested without a terminal;
``select`` is the only part that reads keys.
"""

import os
import re
import sys
from dataclasses import dataclass, replace
from typing import Any, Callable, Optional, Sequence

import click
import typer
from rich.console import Console
from rich.markup import escape
from rich.text import Text

#: Returned by ``select`` for the ``(leave unset)`` row.
UNSET: Any = object()

#: The raw keys each action arrives as: POSIX escape sequences, then Windows'
#: two-character codes (``click.getchar`` joins the ``\xe0``/``\x00`` prefix).
KEYS = {
    "up": ("\x1b[A", "\x1bOA", "\xe0H", "\x00H", "k"),
    "down": ("\x1b[B", "\x1bOB", "\xe0P", "\x00P", "j"),
    "home": ("\x1b[H", "\x1bOH", "\x1b[1~", "\xe0G", "\x00G"),
    "end": ("\x1b[F", "\x1bOF", "\x1b[4~", "\xe0O", "\x00O"),
    "enter": ("\r", "\n"),
    "cancel": ("\x1b", "\x03", "\x04"),
}
ACTIONS = {key: action for action, keys in KEYS.items() for key in keys}

#: Set (to anything but 0/false/no) to keep the typed prompts in a terminal.
NO_MENU_ENV = "REFLOWFY_NO_MENU"


#: One key in a chunk read from the terminal: a CSI sequence (ESC [ params final), an
#: SS3 sequence (ESC O x), a Windows two-character code, or a single character.
_KEY = re.compile(r"\x1b\[[0-9;]*[A-Za-z~]|\x1bO.|[\xe0\x00].|.", re.DOTALL)


def split_keys(chunk: str) -> list[str]:
    """The keys in one read: a held-down arrow or fast typing can arrive together
    (``click.getchar`` reads up to 32 bytes), e.g. ``"\x1b[B\x1b[B\r"``."""
    return _KEY.findall(chunk)


@dataclass(frozen=True)
class State:
    index: int
    count: int
    done: bool = False
    cancelled: bool = False


def step(state: State, key: str) -> State:
    """The state after one key. Unknown keys change nothing; the cursor stops at
    the ends; a digit 1-9 jumps to that row when there is one."""
    action = ACTIONS.get(key)
    if action == "up":
        return replace(state, index=max(state.index - 1, 0))
    if action == "down":
        return replace(state, index=min(state.index + 1, state.count - 1))
    if action == "home":
        return replace(state, index=0)
    if action == "end":
        return replace(state, index=state.count - 1)
    if action == "enter":
        return replace(state, done=True)
    if action == "cancel":
        return replace(state, cancelled=True)
    if len(key) == 1 and key.isdigit() and 1 <= int(key) <= state.count:
        return replace(state, index=int(key) - 1)
    return state


def label(value: Any) -> str:
    """How a choice is shown: a string as it is, anything else as its repr."""
    return value if isinstance(value, str) else repr(value)


def render(options: Sequence[Any], state: State, default: Any = UNSET) -> Text:
    """The list, the cursor on ``state.index``. ``UNSET`` in ``options`` is the
    ``(leave unset)`` row."""
    lines: list[str] = []
    for i, option in enumerate(options):
        cursor = "❯" if i == state.index else " "
        name = "(leave unset)" if option is UNSET else escape(label(option))
        mark = " [dim](default)[/dim]" if default is not UNSET and option == default else ""
        row = f"      {cursor} {name}{mark}"
        lines.append(f"[bold cyan]{row}[/bold cyan]" if i == state.index else row)
    lines.append("      [dim]↑/↓ move · Enter picks · Esc cancels[/dim]")
    return Text.from_markup("\n".join(lines))


def interactive() -> bool:
    """Whether a picker can be shown: both ends are a terminal, and the user did
    not turn it off. Piped input and CI keep the typed prompts."""
    if os.environ.get(NO_MENU_ENV, "").strip().lower() not in ("", "0", "false", "no"):
        return False
    return sys.stdin.isatty() and sys.stdout.isatty()


def select(
    title: str,
    options: Sequence[Any],
    *,
    default: Any = UNSET,
    allow_unset: bool = False,
    console: Optional[Console] = None,
    getchar: Callable[[], str] = click.getchar,
) -> Any:
    """Show ``options`` and return the one picked (``UNSET`` for the
    ``(leave unset)`` row, shown first when ``allow_unset``). The cursor starts on
    ``default`` when it is one of them. Esc or Ctrl-C raises ``typer.Abort``.
    """
    from rich.live import Live

    rows = [UNSET, *options] if allow_unset else list(options)
    start = rows.index(default) if default is not UNSET and default in rows else 0
    state = State(index=start, count=len(rows))
    out = console or Console()
    out.print(f"    → {escape(title)}")
    with Live(
        render(rows, state, default), console=out, auto_refresh=False, transient=True
    ) as live:
        while not (state.done or state.cancelled):
            try:
                chunk = getchar()
            except (KeyboardInterrupt, EOFError):
                chunk = "\x03"
            for key in split_keys(chunk):
                state = step(state, key)
                if state.done or state.cancelled:
                    break
            live.update(render(rows, state, default), refresh=True)
    if state.cancelled:
        # typer's own Abort: typer 0.29+ vendors click, and its CLI does not catch the
        # separate click package's Abort (a traceback instead of "Aborted!").
        raise typer.Abort()
    return rows[state.index]
