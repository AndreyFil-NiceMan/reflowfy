"""``reflowfy docs``: the framework documentation in the terminal, online or not.

Reads the bundle :func:`reflowfy.agent.library.current` finds (``REFLOWFY_DOCS``, else the cache
``reflowfy docs update`` fills from a docs server, else the copy in the package): the same pages
``reflowfy mcp`` serves to agents.
"""

import os
from typing import Optional

import typer

from reflowfy.agent import OVERVIEW, UnknownTopic, topic_text, topic_url
from reflowfy.agent import library
from reflowfy.cli.utils import console

#: ``reflowfy docs update``: a word no page id is.
UPDATE = "update"


def _fail(message: str, code: int) -> typer.Exit:
    console.print(f"❌ {message}", style="red", markup=False, soft_wrap=True)
    return typer.Exit(code=code)


def _list(bundle: library.Bundle) -> None:
    console.print(
        f"Reflowfy docs {bundle.version} from {bundle.origin} (commit {bundle.commit[:12]})",
        style="dim",
        markup=False,
        soft_wrap=True,
    )
    console.print("Pages (reflowfy docs <page>; the last part of the id is enough):", style="bold")
    console.print(
        f"  {OVERVIEW:<44}Start here: workflow, rules, which page to read", soft_wrap=True
    )
    section = None
    for page in bundle.pages:
        if page.section != section:
            section = page.section
            if section:
                console.print(section, style="bold", markup=False)
        console.print(f"  {page.id:<44}{page.title}", markup=False, soft_wrap=True)
    console.print(
        f"Also accepted: {', '.join(bundle.aliases)}. Add --url for the page's address online, "
        '--search "question" to search.',
        markup=False,
        soft_wrap=True,
    )


def _search(bundle: library.Bundle, query: str, limit: int) -> None:
    results = bundle.search(query, limit)
    if not results:
        raise _fail(f"nothing matches '{query}'. Run `reflowfy docs` to list the pages.", 1)
    for hit in results:
        heading = f" › {hit['heading']}" if hit["heading"] != hit["title"] else ""
        typer.echo(f"{hit['id']}{heading}\n  {hit['url']}")
        typer.echo("  " + " ".join(hit["excerpt"].split())[:300] + "\n")


def _update(source: Optional[str], reset: bool) -> None:
    from reflowfy import __version__

    if reset:
        removed = library.clear_cache()
        note = "removed the downloaded docs" if removed else "no downloaded docs to remove"
        console.print(f"✅ {note}; reading the package's copy", markup=False, soft_wrap=True)
        return
    try:
        bundle = library.update(source or "", __version__)
    except library.BundleError as exc:
        raise _fail(str(exc), 1)
    console.print(
        f"✅ {len(bundle.pages)} pages of the {bundle.version} docs (commit "
        f"{bundle.commit[:12]}) saved to {library.cache_dir()}",
        style="green",
        markup=False,
        soft_wrap=True,
    )
    if os.environ.get(library.ENV_BUNDLE, "").strip():
        console.print(
            f"⚠️  {library.ENV_BUNDLE} is set: `reflowfy docs` and `reflowfy mcp` read it, not "
            "these, until it is unset.",
            style="yellow",
            markup=False,
            soft_wrap=True,
        )


def register(app: typer.Typer) -> None:
    """Register the docs command."""

    @app.command()
    def docs(
        topic: Optional[str] = typer.Argument(
            None, help="Page to print; leave out to list them; `update` to download them."
        ),
        url: bool = typer.Option(False, "--url", help="Print the page's address online instead."),
        search: Optional[str] = typer.Option(
            None, "--search", "-s", help="Search the pages for a question or words."
        ),
        limit: int = typer.Option(5, "--limit", min=1, max=20, help="Results for --search."),
        source: Optional[str] = typer.Option(
            None,
            "--from",
            help="update: the docs server's address (default: $REFLOWFY_DOCS_URL).",
        ),
        reset: bool = typer.Option(
            False, "--reset", help="update: drop the downloaded docs, read the package's again."
        ),
    ) -> None:
        """
        Print Reflowfy's documentation: the pages of the docs site, offline.

        Reads $REFLOWFY_DOCS when set, else the pages `reflowfy docs update` downloaded from
        your docs server, else the copy inside the package (as of this release). The same
        pages `reflowfy mcp` serves to coding agents.
        """
        if topic == UPDATE:
            _update(source, reset)
            return
        if source is not None or reset:
            raise _fail("--from and --reset go with `reflowfy docs update`.", 2)
        if search is not None and topic is not None:
            raise _fail("Give a page or --search, not both.", 2)
        try:
            bundle = library.current()
        except library.BundleError as exc:
            raise _fail(str(exc), 1)
        if search is not None:
            _search(bundle, search, limit)
            return
        if topic is None:
            _list(bundle)
            return
        try:
            text = topic_url(topic) if url else topic_text(topic)
        except UnknownTopic as exc:
            raise _fail(str(exc), 2)
        # echo, not rich: the text is Markdown with [brackets] that rich would eat.
        typer.echo(text)
