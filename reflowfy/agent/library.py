"""The documentation bundle: the docs site's pages as Markdown, wherever they come from.

A bundle is what the docs server publishes at ``/agent/<version>/bundle.tar.gz``
(reflowfy-docs ``agent/reflowfy_docs/bundle.py``): ``manifest.json`` (commit, site, version,
aliases, and each page's id, title, section, URL, description and sha256), ``search.json``
(the pages cut at their headings) and ``pages/<id>.md``. ``reflowfy docs`` and
``reflowfy mcp`` read one, found in this order:

1. ``REFLOWFY_DOCS`` — a bundle folder or ``bundle.tar.gz`` (e.g. baked into an image);
2. the cache ``$XDG_CACHE_HOME/reflowfy/docs`` (``~/.cache``), filled by ``reflowfy docs update``
   from a docs server, so a docs fix reaches agents with no reflowfy release;
3. the copy inside this package, refreshed at each release (``scripts/sync_agent_docs.py``).

The search here is the docs server's (BM25 over the sections, page id, title and heading weighed
above the text, light stemming): a project offline gets the same answers as one online.
"""

import difflib
import hashlib
import io
import json
import math
import os
import re
import shutil
import tarfile
import tempfile
from collections import Counter
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Tuple

from reflowfy.observability.logging import get_logger

if TYPE_CHECKING:
    import httpx

logger = get_logger(__name__)

PACKAGED_DIR = Path(__file__).parent / "content" / "docs"
ENV_BUNDLE = "REFLOWFY_DOCS"
ENV_URL = "REFLOWFY_DOCS_URL"
#: Biggest bundle ``docs update`` accepts (today's is ~120 KB).
MAX_BUNDLE_BYTES = 20 * 1024 * 1024
MAX_UNPACKED_BYTES = 5 * MAX_BUNDLE_BYTES

#: The topic names of the skill's first release, for a manifest that does not carry them.
DEFAULT_ALIASES: Dict[str, str] = {
    "pipeline": "core-concepts/pipelines/abstract-pipeline",
    "sources": "core-concepts/sources",
    "transformations": "core-concepts/transformations",
    "destinations": "core-concepts/destinations",
    "chaining": "operations/chaining",
    "reliability": "operations/retries",
    "testing": "testing/testing-pipelines",
    "operations": "operations/executions",
}


class UnknownTopic(ValueError):
    """No page answers to that name (the message says what to try)."""


class BundleError(RuntimeError):
    """A bundle that cannot be read, or a download that is not one."""


@dataclass(frozen=True)
class Page:
    """One page of the documentation site."""

    id: str
    title: str
    section: str
    url: str
    description: str = ""

    @property
    def path(self) -> str:
        """Where the page sits inside a bundle."""
        return f"pages/{self.id}.md"

    def summary(self) -> Dict[str, str]:
        return {
            "id": self.id,
            "title": self.title,
            "section": self.section,
            "url": self.url,
            "description": self.description,
        }


def cache_dir() -> Path:
    base = os.environ.get("XDG_CACHE_HOME") or str(Path.home() / ".cache")
    return Path(base) / "reflowfy" / "docs"


class Bundle:
    """One bundle's pages, read from a folder or from the bytes of a ``bundle.tar.gz``."""

    def __init__(self, files: Dict[str, bytes], origin: str) -> None:
        self.origin = origin
        self._files = files
        try:
            manifest: Dict[str, Any] = json.loads(files["manifest.json"])
            self.pages: List[Page] = [
                Page(p["id"], p["title"], p["section"], p["url"], p.get("description", ""))
                for p in manifest["pages"]
            ]
        except (KeyError, TypeError, ValueError) as exc:
            raise BundleError(f"{origin}: no valid manifest.json ({exc})") from exc
        self.manifest = manifest
        self.commit = str(manifest.get("commit", "unknown"))
        self.version = str(manifest.get("version", "unknown"))
        self.site = str(manifest.get("site", ""))
        self.aliases: Dict[str, str] = manifest.get("aliases") or DEFAULT_ALIASES
        self._by_id = {p.id: p for p in self.pages}

    @classmethod
    def from_folder(cls, folder: Path, origin: Optional[str] = None) -> "Bundle":
        files = {
            p.relative_to(folder).as_posix(): p.read_bytes()
            for p in folder.rglob("*")
            if p.is_file() and p.suffix in (".md", ".json")
        }
        return cls(files, origin or str(folder))

    @classmethod
    def from_tarball(cls, data: bytes, origin: str) -> "Bundle":
        files: Dict[str, bytes] = {}
        total = 0
        try:
            with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as tar:
                for member in tar.getmembers():
                    name = member.name
                    outside = name.startswith("/") or "\\" in name or ".." in name.split("/")
                    if not member.isfile() or outside:
                        continue
                    total += member.size
                    if total > MAX_UNPACKED_BYTES:
                        raise BundleError(
                            f"{origin}: unpacks to more than {MAX_UNPACKED_BYTES} bytes"
                        )
                    extracted = tar.extractfile(member)
                    if extracted is not None:
                        files[name.removeprefix("./")] = extracted.read()
        except (tarfile.TarError, OSError, EOFError) as exc:
            raise BundleError(f"{origin}: not a bundle.tar.gz ({exc})") from exc
        return cls(files, origin)

    @classmethod
    def load(cls, location: Path) -> "Bundle":
        if location.is_dir():
            return cls.from_folder(location)
        if not location.is_file():
            raise BundleError(f"{location}: no such bundle folder or file")
        return cls.from_tarball(location.read_bytes(), str(location))

    def verify(self) -> None:
        """Every page is there and matches its manifest hash, and the search index reads.

        Raises :class:`BundleError`.
        """
        for entry in self.manifest["pages"]:
            data = self._files.get(f"pages/{entry['id']}.md")
            if data is None:
                raise BundleError(f"{self.origin}: page {entry['id']} is missing")
            if hashlib.sha256(data).hexdigest() != entry.get("sha256"):
                raise BundleError(f"{self.origin}: page {entry['id']} does not match its hash")
        try:
            _ = self._index
        except (ValueError, TypeError, KeyError, AttributeError) as exc:
            raise BundleError(f"{self.origin}: search.json is not a search index ({exc})") from exc

    def resolve(self, topic: str) -> Page:
        """A page by id, unique last part of an id, or topic name. Raises :class:`UnknownTopic`."""
        wanted = topic.strip().strip("/").removesuffix(".md")
        wanted = self.aliases.get(wanted, wanted)
        if wanted in self._by_id:
            return self._by_id[wanted]
        tail = [p for p in self.pages if p.id.rsplit("/", 1)[-1] == wanted]
        if len(tail) == 1:
            return tail[0]
        if tail:
            listed = ", ".join(p.id for p in tail)
            raise UnknownTopic(f"topic '{topic}' is ambiguous: {listed}")
        names = [p.id for p in self.pages] + [p.id.rsplit("/", 1)[-1] for p in self.pages]
        near = [p.id for p in self.pages if wanted and wanted in p.id]
        near += difflib.get_close_matches(wanted, names + list(self.aliases), n=5, cutoff=0.6)
        near = list(dict.fromkeys(near))[:5]
        hint = f"Did you mean: {', '.join(near)}? " if near else ""
        raise UnknownTopic(f"unknown topic '{topic}'. {hint}Run `reflowfy docs` to list them.")

    @property
    def files(self) -> Dict[str, bytes]:
        """Every file of the bundle, keyed by its path inside it."""
        return dict(self._files)

    def text(self, page: Page) -> str:
        return self._files[page.path].decode("utf-8")

    @cached_property
    def _index(self) -> "SearchIndex":
        raw = self._files.get("search.json")
        return SearchIndex(json.loads(raw) if raw else [])

    def search(self, query: str, limit: int = 5) -> List[Dict[str, Any]]:
        return self._index.search(query, limit)


# --- search ---------------------------------------------------------------------------------

TOKEN = re.compile(r"[a-z0-9_]+")
WEIGHTS = {"id": 3.0, "title": 3.0, "heading": 2.5, "text": 1.0}
STOPWORDS = frozenset(
    "a an and are as at be by can do does for from how i if in is it its me my of on or "
    "should so that the this to use what when where which why with you your".split()
)
EXCERPT_CHARS = 400


def stem(word: str) -> str:
    """A light English stem, enough for "retries"/"retrying"/"retry" to meet."""
    if len(word) <= 4 or "_" in word:
        return word
    for suffix, replacement in (("ies", "y"), ("ing", ""), ("ed", ""), ("es", ""), ("s", "")):
        if word.endswith(suffix) and not word.endswith("ss"):
            base = word[: -len(suffix)] + replacement
            return base if len(base) >= 3 else word
    return word


def tokens(text: str) -> List[str]:
    return [stem(w) for w in TOKEN.findall(text.lower()) if w not in STOPWORDS]


class SearchIndex:
    """BM25 over the pages' sections; the same scoring as the docs server's."""

    K1 = 1.2
    B = 0.75

    def __init__(self, sections: List[Dict[str, str]]) -> None:
        self.sections = sections
        self.fields = [
            {
                field: Counter(tokens(s.get(field, "").replace("/", " ").replace("-", " ")))
                for field in WEIGHTS
            }
            for s in sections
        ]
        self.lengths = [sum(f["text"].values()) for f in self.fields]
        self.average = (sum(self.lengths) / len(self.lengths)) if self.lengths else 1.0
        document_frequency: Counter[str] = Counter()
        for f in self.fields:
            document_frequency.update(set[str]().union(*f.values()))
        n = len(sections)
        self.idf = {
            term: math.log(1 + (n - df + 0.5) / (df + 0.5))
            for term, df in document_frequency.items()
        }

    def _score(self, i: int, terms: List[str]) -> float:
        score = 0.0
        norm = 1 - self.B + self.B * self.lengths[i] / (self.average or 1.0)
        for term in terms:
            idf = self.idf.get(term)
            if idf is None:
                continue
            for field, weight in WEIGHTS.items():
                tf = self.fields[i][field][term]
                if tf:
                    # Length normalisation is for the body only: a title is short by nature.
                    k = self.K1 * (norm if field == "text" else 1.0)
                    score += weight * idf * tf * (self.K1 + 1) / (tf + k)
        return score

    def search(self, query: str, limit: int = 5) -> List[Dict[str, Any]]:
        terms = list(dict.fromkeys(tokens(query)))
        if not terms:
            return []
        typed = [w for w in TOKEN.findall(query.lower()) if w not in STOPWORDS]
        phrase = query.strip().lower()
        scored: List[Tuple[float, int]] = []
        for i, section in enumerate(self.sections):
            score = self._score(i, terms)
            if score <= 0:
                continue
            if len(terms) > 1 and phrase in section.get("text", "").lower():
                score *= 1.5
            scored.append((score, i))
        scored.sort(key=lambda pair: (-pair[0], pair[1]))
        results: List[Dict[str, Any]] = []
        for score, i in scored[: max(1, min(limit, 20))]:
            s = self.sections[i]
            results.append(
                {
                    "id": s["id"],
                    "title": s.get("title", ""),
                    "heading": s.get("heading", ""),
                    "url": s.get("url", ""),
                    "excerpt": excerpt(s.get("text", ""), typed + terms),
                    "score": round(score, 3),
                }
            )
        return results


def excerpt(text: str, terms: List[str]) -> str:
    """About ``EXCERPT_CHARS`` of ``text`` around the first query word found."""
    lowered = text.lower()
    hits = [lowered.find(t) for t in terms if lowered.find(t) >= 0]
    start = max(0, min(hits) - EXCERPT_CHARS // 4) if hits else 0
    if start:
        space = text.find(" ", start)
        start = space + 1 if 0 <= space < start + 40 else start
    piece = text[start : start + EXCERPT_CHARS].strip()
    return ("…" if start else "") + piece + ("…" if start + EXCERPT_CHARS < len(text) else "")


# --- where the bundle comes from ------------------------------------------------------------


def packaged() -> Bundle:
    """The copy shipped in this package."""
    return Bundle.from_folder(PACKAGED_DIR, origin="the reflowfy package")


def current() -> Bundle:
    """The bundle to read now: ``REFLOWFY_DOCS``, else the cache, else the packaged copy.

    Each is checked against its manifest. A cache that fails is skipped (logged); a broken
    ``REFLOWFY_DOCS`` is an error, since someone asked for it.
    """
    explicit = os.environ.get(ENV_BUNDLE, "").strip()
    if explicit:
        bundle = Bundle.load(Path(explicit).expanduser())
        bundle.verify()
        bundle.origin = f"{ENV_BUNDLE}={explicit}"
        return bundle
    cached = cache_dir()
    if (cached / "manifest.json").is_file():
        try:
            bundle = Bundle.from_folder(cached)
            bundle.verify()
            source = (
                (cached / "source.txt").read_text("utf-8").strip()
                if (cached / "source.txt").is_file()
                else ""
            )
            bundle.origin = f"the cache {cached}" + (f", updated from {source}" if source else "")
            return bundle
        except (BundleError, OSError, UnicodeDecodeError) as exc:
            logger.warning("docs_cache_unreadable", extra={"docs_error": str(exc)})
    return packaged()


# --- reflowfy docs update -------------------------------------------------------------------


def docs_url(url: Optional[str] = None) -> Optional[str]:
    """The docs server's address: the argument, else ``REFLOWFY_DOCS_URL``; never ``/mcp``."""
    chosen = (url or os.environ.get(ENV_URL, "")).strip().rstrip("/")
    return chosen.removesuffix("/mcp") or None


def _pick_version(listing: Dict[str, Any], installed: str) -> str:
    versions = [str(v) for v in listing.get("versions", [])]
    return installed if installed in versions else "latest"


def update(
    url: str,
    installed: str,
    timeout: float = 30.0,
    transport: Optional["httpx.BaseTransport"] = None,
) -> Bundle:
    """Download the docs server's bundle into the cache and return it.

    Takes the installed reflowfy version's bundle when the server has it, else ``latest``.
    The download is checked (every page against its hash) before it replaces the cache.
    """
    import httpx

    base = docs_url(url)
    if base is None:
        raise BundleError(f"no docs server address: pass --from or set {ENV_URL}")
    try:
        with httpx.Client(timeout=timeout, follow_redirects=True, transport=transport) as client:
            listing = client.get(f"{base}/agent/versions.json")
            listing.raise_for_status()
            version = _pick_version(listing.json(), installed)
            response = client.get(f"{base}/agent/{version}/bundle.tar.gz")
            response.raise_for_status()
    except (httpx.HTTPError, ValueError) as exc:
        raise BundleError(f"could not download the docs from {base}: {exc}") from exc
    if len(response.content) > MAX_BUNDLE_BYTES:
        raise BundleError(f"{base}: the bundle is larger than {MAX_BUNDLE_BYTES} bytes")
    bundle = Bundle.from_tarball(response.content, f"{base} ({version})")
    bundle.verify()
    _replace_cache(bundle, base)
    logger.info(
        "docs_bundle_updated",
        extra={
            "docs_server": base,
            "docs_version": version,
            "docs_commit": bundle.commit,
            "pages": len(bundle.pages),
        },
    )
    return bundle


def _replace_cache(bundle: Bundle, source: str) -> None:
    target = cache_dir()
    target.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".docs-", dir=target.parent))
    try:
        for name, data in bundle.files.items():
            path = staging / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
        (staging / "source.txt").write_text(source + "\n", encoding="utf-8")
        if target.exists():
            shutil.rmtree(target)
        staging.rename(target)
    finally:
        if staging.exists():
            shutil.rmtree(staging, ignore_errors=True)


def clear_cache() -> bool:
    """Remove the downloaded bundle, so the packaged copy is read again."""
    target = cache_dir()
    if not target.exists():
        return False
    shutil.rmtree(target)
    return True
