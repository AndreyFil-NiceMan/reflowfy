"""``reflowfy docs``: the framework documentation, printed from the installed package."""

from typing import Optional

import typer

from reflowfy.agent import OVERVIEW, TOPICS, UnknownTopic, topic_text
from reflowfy.cli.utils import console


def register(app: typer.Typer) -> None:
    """Register the docs command."""

    @app.command()
    def docs(
        topic: Optional[str] = typer.Argument(None, help="Topic to print; leave out to list them."),
    ) -> None:
        """
        Print Reflowfy's documentation (works offline: it ships inside the package).

        The same text the agent skill is made of, for any tool or person.
        """
        if topic is None:
            console.print("Topics (reflowfy docs <topic>):", style="bold")
            console.print(
                f"  {OVERVIEW:<16}Start here: workflow, rules, which topic to read", soft_wrap=True
            )
            for name, summary in TOPICS.items():
                console.print(f"  {name:<16}{summary}", markup=False, soft_wrap=True)
            return
        try:
            text = topic_text(topic)
        except UnknownTopic as exc:
            console.print(f"❌ {exc}", style="red", markup=False, soft_wrap=True)
            raise typer.Exit(code=2)
        # echo, not rich: the text is Markdown with [brackets] that rich would eat.
        typer.echo(text)
