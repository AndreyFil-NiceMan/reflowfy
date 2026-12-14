"""Where ``reflowfy docs`` / ``reflowfy mcp`` read the documentation, and ``docs update``."""

import gzip
import hashlib
import io
import json
import logging
import tarfile
from pathlib import Path
from typing import Callable, Dict, List, Optional

import httpx
import pytest
from typer.testing import CliRunner

from reflowfy.agent import library
from reflowfy.cli.main import app

runner = CliRunner()

PAGE = "# Retries\n\n> Online: https://docs.example.com/operations/retries\n\nRetry things.\n"


def bundle_files(
    version: str = "9.9.9", page: str = PAGE, sha: Optional[str] = None
) -> Dict[str, bytes]:
    manifest = {
        "commit": "c0ffee" * 6 + "abcd",
        "site": "https://docs.example.com",
        "version": version,
        "pages": [
            {
                "id": "operations/retries",
                "title": "Retries",
                "section": "Running Pipelines",
                "url": "https://docs.example.com/operations/retries",
                "description": "Retry things.",
                "sha256": sha or hashlib.sha256(page.encode()).hexdigest(),
            }
        ],
    }
    search = [
        {
            "id": "operations/retries",
            "title": "Retries",
            "section": "Running Pipelines",
            "heading": "Retries",
            "url": "https://docs.example.com/operations/retries",
            "text": "Retry things.",
        }
    ]
    return {
        "manifest.json": json.dumps(manifest).encode(),
        "search.json": json.dumps(search).encode(),
        "pages/operations/retries.md": page.encode(),
    }


def tarball(files: Dict[str, bytes]) -> bytes:
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w") as tar:
        for name, data in files.items():
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return gzip.compress(raw.getvalue())


def write_folder(folder: Path, files: Dict[str, bytes]) -> Path:
    for name, data in files.items():
        (folder / name).parent.mkdir(parents=True, exist_ok=True)
        (folder / name).write_bytes(data)
    return folder


@pytest.fixture(autouse=True)
def _isolated(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(library.ENV_BUNDLE, raising=False)
    monkeypatch.delenv(library.ENV_URL, raising=False)
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "xdg"))


class Server(httpx.MockTransport):
    """A MockTransport that keeps the paths it was asked for."""

    def __init__(self, answer: Callable[[httpx.Request], httpx.Response], asked: List[str]):
        super().__init__(answer)
        self.asked = asked


def server(versions: List[str], bundles: Dict[str, bytes], status: int = 200) -> Server:
    """A docs server: /agent/versions.json and /agent/<v>/bundle.tar.gz."""
    asked: List[str] = []

    def answer(request: httpx.Request) -> httpx.Response:
        asked.append(request.url.path)
        if request.url.path == "/agent/versions.json":
            return httpx.Response(status, json={"latest": versions[0], "versions": versions})
        for version, data in bundles.items():
            if request.url.path == f"/agent/{version}/bundle.tar.gz":
                return httpx.Response(200, content=data)
        return httpx.Response(404)

    return Server(answer, asked)


class TestBundle:
    def test_a_folder_and_a_tarball_read_the_same(self, tmp_path: Path) -> None:
        files = bundle_files()
        folder = library.Bundle.load(write_folder(tmp_path / "b", files))
        packed = tmp_path / "bundle.tar.gz"
        packed.write_bytes(tarball(files))
        archive = library.Bundle.load(packed)
        for bundle in (folder, archive):
            assert bundle.version == "9.9.9" and bundle.site == "https://docs.example.com"
            assert bundle.text(bundle.resolve("retries")) == PAGE
            assert bundle.resolve("reliability").id == "operations/retries"  # default aliases
            assert bundle.search("retrying")[0]["id"] == "operations/retries"
            assert bundle.files.keys() == files.keys()
            bundle.verify()

    def test_a_tarball_entry_outside_the_bundle_is_ignored(self) -> None:
        files = {**bundle_files(), "../evil.md": b"x", "/abs.md": b"y", "pages\\..\\x.md": b"z"}
        bundle = library.Bundle.from_tarball(tarball(files), "t")
        assert set(bundle.files) == set(bundle_files())
        prefixed = {f"./{name}": data for name, data in bundle_files().items()}
        assert library.Bundle.from_tarball(tarball(prefixed), "t").files == bundle_files()

    def test_a_tarball_that_unpacks_too_large_is_refused(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(library, "MAX_UNPACKED_BYTES", 10)
        with pytest.raises(library.BundleError, match="unpacks to more than 10 bytes"):
            library.Bundle.from_tarball(tarball(bundle_files()), "t")

    @pytest.mark.parametrize(
        "make,message",
        [
            (lambda p: p / "missing", "no such bundle folder or file"),
            (
                lambda p: (p / "x.tar.gz").write_bytes(b"not gzip") and p / "x.tar.gz",
                "not a bundle",
            ),
            (lambda p: write_folder(p / "f", {"manifest.json": b"{}"}), "no valid manifest.json"),
        ],
    )
    def test_what_is_not_a_bundle(
        self, tmp_path: Path, make: Callable[[Path], Path], message: str
    ) -> None:
        with pytest.raises(library.BundleError, match=message):
            library.Bundle.load(make(tmp_path))

    def test_verify_catches_a_bad_search_index_or_a_page_without_a_hash(self) -> None:
        files = {**bundle_files(), "search.json": b"{not json"}
        with pytest.raises(library.BundleError, match="search.json is not a search index"):
            library.Bundle(files, "t").verify()
        files = bundle_files()
        manifest = json.loads(files["manifest.json"])
        del manifest["pages"][0]["sha256"]
        files["manifest.json"] = json.dumps(manifest).encode()
        with pytest.raises(library.BundleError, match="does not match its hash"):
            library.Bundle(files, "t").verify()

    def test_the_manifest_s_own_aliases_resolve_and_are_listed(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        files = bundle_files()
        manifest = json.loads(files["manifest.json"])
        manifest["aliases"] = {"again": "operations/retries"}
        files["manifest.json"] = json.dumps(manifest).encode()
        monkeypatch.setenv(library.ENV_BUNDLE, str(write_folder(tmp_path / "b", files)))
        assert library.current().resolve("again").id == "operations/retries"
        listing = runner.invoke(app, ["docs"])
        assert listing.exit_code == 0 and "Also accepted: again." in listing.output

    def test_verify_catches_a_missing_or_edited_page(self) -> None:
        files = bundle_files(sha="0" * 64)
        with pytest.raises(library.BundleError, match="does not match its hash"):
            library.Bundle(files, "t").verify()
        del files["pages/operations/retries.md"]
        with pytest.raises(library.BundleError, match="is missing"):
            library.Bundle(files, "t").verify()

    def test_resolve_suggests_close_names(self) -> None:
        bundle = library.Bundle(bundle_files(), "t")
        with pytest.raises(library.UnknownTopic, match="Did you mean: operations/retries"):
            bundle.resolve("retri")
        with pytest.raises(library.UnknownTopic, match="Run `reflowfy docs`"):
            bundle.resolve("zzz")

    def test_no_search_index_finds_nothing(self) -> None:
        files = bundle_files()
        del files["search.json"]
        assert library.Bundle(files, "t").search("retry") == []

    def test_search_ignores_stopwords_and_caps_the_limit(self) -> None:
        bundle = library.packaged()
        assert bundle.search("the of a") == []
        assert len(bundle.search("pipeline", limit=500)) == 20
        hit = bundle.search("how do I retry a failed job", limit=1)[0]
        assert hit["id"] == "operations/retries" and hit["excerpt"]

    @pytest.mark.parametrize(
        "word,stemmed",
        [("retries", "retry"), ("retrying", "retry"), ("headers", "header"), ("class", "class")],
    )
    def test_stem(self, word: str, stemmed: str) -> None:
        assert library.stem(word) == stemmed


class TestWhereTheDocsComeFrom:
    def test_the_packaged_copy_when_nothing_else(self) -> None:
        assert library.current().origin == "the reflowfy package"

    def test_the_cache_wins_over_the_package(self) -> None:
        write_folder(library.cache_dir(), bundle_files())
        (library.cache_dir() / "source.txt").write_text("https://docs.example.com\n")
        bundle = library.current()
        assert bundle.version == "9.9.9"
        assert bundle.origin.endswith("updated from https://docs.example.com")

    def test_reflowfy_docs_wins_over_the_cache(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        write_folder(library.cache_dir(), bundle_files("1.0.0"))
        packed = tmp_path / "b.tar.gz"
        packed.write_bytes(tarball(bundle_files("2.0.0")))
        monkeypatch.setenv(library.ENV_BUNDLE, str(packed))
        bundle = library.current()
        assert bundle.version == "2.0.0" and bundle.origin == f"REFLOWFY_DOCS={packed}"

    def test_a_broken_cache_falls_back_to_the_package_and_says_so(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        write_folder(library.cache_dir(), {"manifest.json": b"{broken"})
        with caplog.at_level(logging.WARNING):
            assert library.current().origin == "the reflowfy package"
        assert any(r.getMessage() == "docs_cache_unreadable" for r in caplog.records)

    def test_a_cache_that_cannot_be_read_falls_back_to_the_package(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        write_folder(library.cache_dir(), bundle_files())

        def refuse(cls: object, folder: Path, origin: object = None) -> None:
            raise PermissionError(13, "Permission denied", str(folder))

        monkeypatch.setattr(library.Bundle, "from_folder", classmethod(refuse))
        with caplog.at_level(logging.WARNING):
            assert library.current().origin == "the reflowfy package"
        assert any(r.getMessage() == "docs_cache_unreadable" for r in caplog.records)

    def test_a_reflowfy_docs_that_does_not_match_its_manifest_is_an_error(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        files = bundle_files()
        del files["pages/operations/retries.md"]
        monkeypatch.setenv(library.ENV_BUNDLE, str(write_folder(tmp_path / "b", files)))
        with pytest.raises(library.BundleError, match="is missing"):
            library.current()

    def test_a_cache_that_does_not_match_its_manifest_is_skipped(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        write_folder(library.cache_dir(), bundle_files(sha="0" * 64))
        with caplog.at_level(logging.WARNING):
            assert library.current().origin == "the reflowfy package"
        assert any(r.getMessage() == "docs_cache_unreadable" for r in caplog.records)

    @pytest.mark.parametrize(
        "given,expected",
        [
            ("https://d.example/", "https://d.example"),
            ("https://d.example/mcp", "https://d.example"),
            ("  ", None),
        ],
    )
    def test_docs_url(self, given: str, expected: Optional[str]) -> None:
        assert library.docs_url(given) == expected

    def test_docs_url_from_the_environment(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv(library.ENV_URL, "https://env.example/mcp/")
        assert library.docs_url() == "https://env.example"


class TestUpdate:
    def test_takes_the_installed_version_when_served(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        transport = server(["latest", "9.9.9"], {"9.9.9": tarball(bundle_files())})
        with caplog.at_level(logging.INFO):
            bundle = library.update("https://d.example/", "9.9.9", transport=transport)
        assert bundle.version == "9.9.9"
        assert transport.asked[-1] == "/agent/9.9.9/bundle.tar.gz"
        cached = library.current()
        assert cached.version == "9.9.9" and "updated from https://d.example" in cached.origin
        record = next(r for r in caplog.records if r.getMessage() == "docs_bundle_updated")
        assert getattr(record, "docs_version") == "9.9.9" and getattr(record, "pages") == 1

    def test_takes_latest_otherwise_and_replaces_the_old_cache(self) -> None:
        write_folder(library.cache_dir(), {**bundle_files("0.1"), "pages/stale.md": b"old"})
        transport = server(["latest"], {"latest": tarball(bundle_files("latest"))})
        library.update("https://d.example", "1.2.3", transport=transport)
        assert not (library.cache_dir() / "pages/stale.md").exists()
        assert library.current().version == "latest"

    def test_a_bundle_that_fails_its_hashes_does_not_replace_the_cache(self) -> None:
        write_folder(library.cache_dir(), bundle_files("0.1"))
        transport = server(["latest"], {"latest": tarball(bundle_files(sha="0" * 64))})
        with pytest.raises(library.BundleError, match="does not match its hash"):
            library.update("https://d.example", "1.2.3", transport=transport)
        assert library.current().version == "0.1"

    @pytest.mark.parametrize(
        "transport,message",
        [
            (server(["latest"], {}, status=500), "could not download the docs"),
            (server(["latest"], {}), "404"),
            (server(["latest"], {"latest": b"x" * (library.MAX_BUNDLE_BYTES + 1)}), "larger than"),
        ],
    )
    def test_download_failures(self, transport: httpx.MockTransport, message: str) -> None:
        with pytest.raises(library.BundleError, match=message):
            library.update("https://d.example", "1.2.3", transport=transport)

    def test_no_address(self) -> None:
        with pytest.raises(library.BundleError, match="REFLOWFY_DOCS_URL"):
            library.update("", "1.2.3")

    def test_clear_cache(self) -> None:
        assert library.clear_cache() is False
        write_folder(library.cache_dir(), bundle_files())
        assert library.clear_cache() is True and not library.cache_dir().exists()


class TestDocsUpdateCommand:
    def test_update_and_reset(self, monkeypatch: pytest.MonkeyPatch) -> None:
        transport = server(["latest"], {"latest": tarball(bundle_files("latest"))})
        real = library.update
        monkeypatch.setattr(
            library, "update", lambda url, installed: real(url, installed, transport=transport)
        )
        result = runner.invoke(app, ["docs", "update", "--from", "https://d.example"])
        assert result.exit_code == 0, result.output
        assert "1 pages of the latest docs" in result.output
        listed = runner.invoke(app, ["docs"]).output
        assert listed.startswith("Reflowfy docs latest from the cache")

        reset = runner.invoke(app, ["docs", "update", "--reset"])
        assert "removed the downloaded docs" in reset.output
        again = runner.invoke(app, ["docs", "update", "--reset"])
        assert "no downloaded docs to remove" in again.output

    def test_update_warns_when_reflowfy_docs_will_still_win(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        transport = server(["latest"], {"latest": tarball(bundle_files("latest"))})
        real = library.update
        monkeypatch.setattr(
            library, "update", lambda url, installed: real(url, installed, transport=transport)
        )
        monkeypatch.setenv(library.ENV_BUNDLE, str(write_folder(tmp_path / "b", bundle_files())))
        result = runner.invoke(app, ["docs", "update", "--from", "https://d.example"])
        assert result.exit_code == 0, result.output
        assert "REFLOWFY_DOCS is set" in result.output

    def test_update_failure_exits_1(self) -> None:
        result = runner.invoke(app, ["docs", "update"])
        assert result.exit_code == 1 and "REFLOWFY_DOCS_URL" in result.output
