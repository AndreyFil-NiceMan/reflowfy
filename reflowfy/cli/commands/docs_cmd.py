"""``reflowfy docs``: the framework documentation, printed from the installed package."""

from typing import Optional

import typer

from reflowfy.agent import ALIASES, OVERVIEW, UnknownTopic, pages, topic_text, topic_url
from reflowfy.cli.utils import console


def _list() -> None:
    console.print("Pages (reflowfy docs <page>; the last part of the id is enough):", style="bold")
    console.print(
        f"  {OVERVIEW:<44}Start here: workflow, rules, which page to read", soft_wrap=True
    )
    section = None
    for page in pages():
        if page.section != section:
            section = page.section
            if section:
                console.print(section, style="bold", markup=False)
        console.print(f"  {page.id:<44}{page.title}", markup=False, soft_wrap=True)
    console.print(
        f"Also accepted: {', '.join(ALIASES)}. Add --url for the page's address online.",
        markup=False,
        soft_wrap=True,
    )


def register(app: typer.Typer) -> None:
    """Register the docs command."""

    @app.command()
    def docs(
        topic: Optional[str] = typer.Argument(None, help="Page to print; leave out to list them."),
        url: bool = typer.Option(False, "--url", help="Print the page's live URL instead."),
    ) -> None:
        """
        Print Reflowfy's documentation (works offline: it ships inside the package).

        The pages of the documentation site, as bundled with this release; the same text
        the agent skill is made of, for any tool or person.
        """
        if topic is None:
            _list()
            return
        try:
            text = topic_url(topic) if url else topic_text(topic)
        except UnknownTopic as exc:
            console.print(f"❌ {exc}", style="red", markup=False, soft_wrap=True)
            raise typer.Exit(code=2)
        # echo, not rich: the text is Markdown with [brackets] that rich would eat.
        typer.echo(text)
