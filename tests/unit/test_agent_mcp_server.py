"""``reflowfy mcp``: the docs over MCP stdio (newline-delimited JSON-RPC 2.0)."""

import io
import json
import sys
from pathlib import Path
from typing import Any, Dict, List

import pytest
from typer.testing import CliRunner

import reflowfy
from reflowfy.agent import library
from reflowfy.agent.mcp_server import PROTOCOL_VERSIONS, TOOLS, DocsServer, run_stdio
from reflowfy.cli.main import app

runner = CliRunner()


@pytest.fixture(autouse=True)
def _isolated(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(library.ENV_BUNDLE, raising=False)
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "xdg"))


@pytest.fixture
def server() -> DocsServer:
    return DocsServer(library.packaged(), "1.2.3")


def request(method: str, params: Any = None, id_: Any = 1) -> Dict[str, Any]:
    message: Dict[str, Any] = {"jsonrpc": "2.0", "id": id_, "method": method}
    if params is not None:
        message["params"] = params
    return message


def call(server: DocsServer, tool: str, **arguments: Any) -> Dict[str, Any]:
    answer = server.handle(request("tools/call", {"name": tool, "arguments": arguments}))
    assert answer is not None and "result" in answer, answer
    result: Dict[str, Any] = answer["result"]
    return result


class TestProtocol:
    def test_initialize_answers_the_client_s_version_when_known(self, server: DocsServer) -> None:
        answer = server.handle(request("initialize", {"protocolVersion": "2024-11-05"}))
        assert answer is not None
        result = answer["result"]
        assert result["protocolVersion"] == "2024-11-05"
        assert result["serverInfo"] == {"name": "reflowfy-docs", "version": "1.2.3"}
        assert result["capabilities"] == {"tools": {"listChanged": False}}
        assert "search_docs" in result["instructions"]
        assert "the reflowfy package" in result["instructions"]

    def test_initialize_offers_its_own_version_otherwise(self, server: DocsServer) -> None:
        answer = server.handle(request("initialize", {"protocolVersion": "1999-01-01"}))
        assert answer is not None and answer["result"]["protocolVersion"] == PROTOCOL_VERSIONS[0]

    def test_ping_and_tools_list(self, server: DocsServer) -> None:
        assert server.handle(request("ping")) == {"jsonrpc": "2.0", "id": 1, "result": {}}
        answer = server.handle(request("tools/list", id_="a"))
        assert answer is not None and answer["id"] == "a"
        assert [t["name"] for t in answer["result"]["tools"]] == [
            "list_pages",
            "get_page",
            "search_docs",
        ]
        assert all(t["inputSchema"]["type"] == "object" for t in TOOLS)

    def test_notifications_and_responses_get_no_answer(self, server: DocsServer) -> None:
        assert server.handle({"jsonrpc": "2.0", "method": "notifications/initialized"}) is None
        assert server.handle({"jsonrpc": "2.0", "id": 7, "result": {}}) is None

    @pytest.mark.parametrize(
        "message,code",
        [
            (request("resources/list"), -32601),
            (request("tools/call", ["not", "an", "object"]), -32602),
            (request("tools/call", {"name": "rm_rf"}), -32602),
            (request("tools/call", {"name": "get_page", "arguments": [1]}), -32602),
            ({"id": 1, "method": "ping"}, -32600),
            ("ping", -32600),
        ],
    )
    def test_errors(self, server: DocsServer, message: Any, code: int) -> None:
        answer = server.handle(message)
        assert answer is not None and answer["error"]["code"] == code

    def test_lines_batches_and_parse_errors(self, server: DocsServer) -> None:
        assert server.handle_line("  \n") == []
        assert server.handle_line("{nope")[0]["error"]["code"] == -32700
        batch = json.dumps([request("ping", id_=1), {"jsonrpc": "2.0", "method": "x"}])
        assert [a["id"] for a in server.handle_line(batch)] == [1]
        assert server.handle_line("[]")[0]["error"]["code"] == -32600

    def test_serve_answers_each_line_in_order(self, server: DocsServer) -> None:
        lines = [json.dumps(request("ping", id_=i)) + "\n" for i in range(3)]
        out = io.StringIO()
        server.serve(lines, out)
        answers = [json.loads(line) for line in out.getvalue().splitlines()]
        assert [a["id"] for a in answers] == [0, 1, 2]


class TestTools:
    def test_list_pages(self, server: DocsServer) -> None:
        result = call(server, "list_pages", section="sources")
        listed = result["structuredContent"]
        assert listed["version"] == reflowfy.__version__
        assert [p["id"] for p in listed["pages"]][0] == "sources/elasticsearch"
        assert json.loads(result["content"][0]["text"]) == listed
        everything = call(server, "list_pages")["structuredContent"]["pages"]
        assert len(everything) == len(library.packaged().pages)

    def test_list_pages_unknown_section(self, server: DocsServer) -> None:
        result = call(server, "list_pages", section="nope")
        assert result["isError"] and "Running Pipelines" in result["content"][0]["text"]

    def test_get_page(self, server: DocsServer) -> None:
        result = call(server, "get_page", id="pipeline", version=reflowfy.__version__)
        assert not result["isError"]
        assert result["content"][0]["text"].startswith("# AbstractPipeline\n")
        assert not call(server, "get_page", id="pipeline", version="latest")["isError"]

    @pytest.mark.parametrize(
        "arguments,message",
        [
            ({"id": "api"}, "ambiguous: sources/api, destinations/api"),
            ({"id": "retri"}, "Did you mean: operations/retries"),
            ({"id": ""}, "id is required"),
            ({"id": "retries", "version": "0.0.1"}, "version '0.0.1' is not served here"),
        ],
    )
    def test_get_page_errors(
        self, server: DocsServer, arguments: Dict[str, Any], message: str
    ) -> None:
        result = call(server, "get_page", **arguments)
        assert result["isError"] and message in result["content"][0]["text"]

    def test_search_docs(self, server: DocsServer) -> None:
        result = call(server, "search_docs", query="kafka message headers", limit=2)
        hits: List[Dict[str, Any]] = result["structuredContent"]["result"]
        assert len(hits) == 2 and hits[0]["id"] == "destinations/kafka"
        assert hits[0]["heading"] == "Message headers: `headers`"

    @pytest.mark.parametrize(
        "arguments,message",
        [({"query": " "}, "query is empty"), ({"query": "x", "limit": "5"}, "limit must be")],
    )
    def test_search_docs_errors(
        self, server: DocsServer, arguments: Dict[str, Any], message: str
    ) -> None:
        result = call(server, "search_docs", **arguments)
        assert result["isError"] and message in result["content"][0]["text"]


class TestStdio:
    def test_run_stdio_keeps_prints_off_the_protocol(
        self, server: DocsServer, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        stdout, stderr = io.StringIO(), io.StringIO()
        lines = [json.dumps(request("ping")) + "\n"]

        class Noisy(DocsServer):
            def handle(self, message: Any) -> Any:
                print("a stray print")
                return super().handle(message)

        monkeypatch.setattr(sys, "stdin", lines)
        monkeypatch.setattr(sys, "stdout", stdout)
        monkeypatch.setattr(sys, "stderr", stderr)
        monkeypatch.setattr("reflowfy.agent.mcp_server.DocsServer", Noisy)
        run_stdio(server.bundle, "1.2.3")
        assert json.loads(stdout.getvalue()) == {"jsonrpc": "2.0", "id": 1, "result": {}}
        assert "a stray print" in stderr.getvalue()

    def test_the_command_serves_until_the_input_ends(self) -> None:
        lines = "\n".join(
            json.dumps(m)
            for m in (
                request("initialize", {"protocolVersion": "2025-06-18"}, id_=1),
                {"jsonrpc": "2.0", "method": "notifications/initialized"},
                request("tools/call", {"name": "get_page", "arguments": {"id": "retries"}}, id_=2),
            )
        )
        result = runner.invoke(app, ["mcp"], input=lines + "\n")
        assert result.exit_code == 0, result.output
        # stdout is the protocol alone: every line is JSON; the status line went to stderr.
        protocol = [json.loads(line) for line in result.stdout.splitlines()]
        assert [a["id"] for a in protocol] == [1, 2]
        assert "reflowfy mcp:" in result.stderr
        assert protocol[1]["result"]["content"][0]["text"].startswith("# Retries")

    def test_the_command_fails_on_a_broken_bundle(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(library.ENV_BUNDLE, str(tmp_path / "missing"))
        result = runner.invoke(app, ["mcp"], input="")
        assert result.exit_code == 1 and "no such bundle" in result.output
