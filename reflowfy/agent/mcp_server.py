"""``reflowfy mcp``: the documentation as an MCP server over stdio, with no network.

The same three tools as the docs server's ``/mcp`` (reflowfy-docs ``agent/``), answered from
the bundle :func:`reflowfy.agent.library.current` finds, so an agent asks the same way online
and offline. MCP over stdio is newline-delimited JSON-RPC 2.0; the handful of methods a
tools-only server answers are written out here rather than pulling in an SDK: nothing to
install, and it runs wherever reflowfy does (Python 3.10 included).

stdout carries the protocol and nothing else: while serving, ``print`` goes to stderr.
"""

import contextlib
import json
import sys
from typing import IO, Any, Callable, Dict, Iterable, List, Optional, cast

from reflowfy.agent.library import Bundle, UnknownTopic

SERVER_NAME = "reflowfy-docs"
#: Protocol revisions this server speaks; it answers a client's own if listed, else the first.
PROTOCOL_VERSIONS = ("2025-06-18", "2025-11-25", "2025-03-26", "2024-11-05")

INSTRUCTIONS = """\
The Reflowfy documentation: how to write, test, run and deploy Reflowfy pipelines.
Use search_docs for a question, get_page to read a page in full (pages link to each other by
relative .md paths: pass the target's id), and list_pages to see every page by section."""

PARSE_ERROR = -32700
INVALID_REQUEST = -32600
METHOD_NOT_FOUND = -32601
INVALID_PARAMS = -32602

_VERSION = {"type": "string", "description": "Docs version; this server has one, see list_pages."}

TOOLS: List[Dict[str, Any]] = [
    {
        "name": "list_pages",
        "description": (
            "Every page of the Reflowfy docs, in reading order: id, title, section, URL and a "
            'one-line description. `section` keeps the sections whose name contains it (e.g. "sources").'
        ),
        "inputSchema": {
            "type": "object",
            "properties": {"section": {"type": "string"}, "version": _VERSION},
        },
    },
    {
        "name": "get_page",
        "description": (
            'One page as Markdown. `id` is a page id ("operations/retries"), its last part when '
            'unique ("retries"), or a topic name ("pipeline", "chaining", "testing").'
        ),
        "inputSchema": {
            "type": "object",
            "properties": {"id": {"type": "string"}, "version": _VERSION},
            "required": ["id"],
        },
    },
    {
        "name": "search_docs",
        "description": (
            "Search the docs. Returns the best-matching sections (page id, heading, URL and a "
            "passage); read a whole page with get_page. `limit` is 1-20."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {"type": "string"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 20, "default": 5},
                "version": _VERSION,
            },
            "required": ["query"],
        },
    },
]


class ToolError(Exception):
    """A tool call that cannot be answered: reported to the agent as a tool error."""


class DocsServer:
    """Answers MCP messages from one bundle."""

    def __init__(self, bundle: Bundle, server_version: str) -> None:
        self.bundle = bundle
        self.server_version = server_version
        self.tools: Dict[str, Callable[[Dict[str, Any]], Any]] = {
            "list_pages": self._list_pages,
            "get_page": self._get_page,
            "search_docs": self._search_docs,
        }

    # --- tools ------------------------------------------------------------------------------

    def _check_version(self, arguments: Dict[str, Any]) -> None:
        wanted = arguments.get("version")
        if wanted in (None, "", "latest", self.bundle.version):
            return
        raise ToolError(
            f"version '{wanted}' is not served here: this server reads the docs of "
            f"{self.bundle.version} ({self.bundle.origin})"
        )

    def _list_pages(self, arguments: Dict[str, Any]) -> Dict[str, Any]:
        self._check_version(arguments)
        section = arguments.get("section")
        pages = [
            p.summary()
            for p in self.bundle.pages
            if not section or str(section).strip().lower() in p.section.lower()
        ]
        if section and not pages:
            names = sorted({p.section for p in self.bundle.pages if p.section})
            raise ToolError(f"no section '{section}'; sections: {', '.join(names)}")
        return {"version": self.bundle.version, "versions": [self.bundle.version], "pages": pages}

    def _get_page(self, arguments: Dict[str, Any]) -> str:
        self._check_version(arguments)
        topic = arguments.get("id")
        if not isinstance(topic, str) or not topic.strip():
            raise ToolError("id is required: a page id, its last part, or a topic name")
        try:
            return self.bundle.text(self.bundle.resolve(topic))
        except UnknownTopic as exc:
            raise ToolError(f"{exc} list_pages lists them all.") from exc

    def _search_docs(self, arguments: Dict[str, Any]) -> Dict[str, Any]:
        self._check_version(arguments)
        query = arguments.get("query")
        if not isinstance(query, str) or not query.strip():
            raise ToolError("query is empty")
        limit = arguments.get("limit", 5)
        if not isinstance(limit, int) or isinstance(limit, bool):
            raise ToolError("limit must be an integer from 1 to 20")
        return {"result": self.bundle.search(query, limit)}

    def call_tool(self, params: Dict[str, Any]) -> Dict[str, Any]:
        name = params.get("name")
        raw: Any = params.get("arguments") or {}
        tool = self.tools.get(str(name))
        if tool is None or not isinstance(raw, dict):
            raise _RpcError(
                INVALID_PARAMS, f"unknown tool '{name}'" if tool is None else "bad arguments"
            )
        try:
            value = tool(cast(Dict[str, Any], raw))
        except ToolError as exc:
            return {"content": [{"type": "text", "text": str(exc)}], "isError": True}
        if isinstance(value, str):
            return {"content": [{"type": "text", "text": value}], "isError": False}
        return {
            "content": [{"type": "text", "text": json.dumps(value, ensure_ascii=False)}],
            "structuredContent": value,
            "isError": False,
        }

    # --- protocol ---------------------------------------------------------------------------

    def _initialize(self, params: Dict[str, Any]) -> Dict[str, Any]:
        asked = params.get("protocolVersion")
        version = asked if asked in PROTOCOL_VERSIONS else PROTOCOL_VERSIONS[0]
        return {
            "protocolVersion": version,
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": SERVER_NAME, "version": self.server_version},
            "instructions": INSTRUCTIONS
            + f"\nThis server reads the docs of reflowfy {self.bundle.version} from "
            f"{self.bundle.origin}.",
        }

    def handle(self, message: Any) -> Optional[Dict[str, Any]]:
        """The answer to one JSON-RPC message; None for a notification."""
        if not isinstance(message, dict):
            return _error(None, INVALID_REQUEST, "not a JSON-RPC 2.0 message")
        body = cast(Dict[str, Any], message)
        if body.get("jsonrpc") != "2.0":
            return _error(None, INVALID_REQUEST, "not a JSON-RPC 2.0 message")
        method = body.get("method")
        if "id" not in body:
            return None  # notifications/initialized, cancelled, …: nothing to answer
        request_id: Any = body["id"]
        if not isinstance(method, str):
            return None  # a response to us: this server sends no requests
        raw: Any = body.get("params") or {}
        try:
            if not isinstance(raw, dict):
                raise _RpcError(INVALID_PARAMS, "params must be an object")
            params = cast(Dict[str, Any], raw)
            if method == "initialize":
                result: Dict[str, Any] = self._initialize(params)
            elif method == "ping":
                result = {}
            elif method == "tools/list":
                result = {"tools": TOOLS}
            elif method == "tools/call":
                result = self.call_tool(params)
            else:
                raise _RpcError(METHOD_NOT_FOUND, f"method not found: {method}")
        except _RpcError as exc:
            return _error(request_id, exc.code, str(exc))
        return {"jsonrpc": "2.0", "id": request_id, "result": result}

    def handle_line(self, line: str) -> List[Dict[str, Any]]:
        """The answers to one line of input (a message, or a batch of them)."""
        if not line.strip():
            return []
        try:
            message = json.loads(line)
        except ValueError:
            return [_error(None, PARSE_ERROR, "parse error")]
        messages: List[Any] = cast(List[Any], message) if isinstance(message, list) else [message]
        if not messages:
            return [_error(None, INVALID_REQUEST, "empty batch")]
        answers = [self.handle(m) for m in messages]
        return [a for a in answers if a is not None]

    def serve(self, lines: Iterable[str], out: IO[str]) -> None:
        """Answer every line of ``lines`` on ``out`` until the input ends."""
        for line in lines:
            for answer in self.handle_line(line):
                out.write(json.dumps(answer, ensure_ascii=False) + "\n")
                out.flush()


class _RpcError(Exception):
    def __init__(self, code: int, message: str) -> None:
        super().__init__(message)
        self.code = code


def _error(request_id: Any, code: int, message: str) -> Dict[str, Any]:
    return {"jsonrpc": "2.0", "id": request_id, "error": {"code": code, "message": message}}


def run_stdio(bundle: Bundle, server_version: str) -> None:
    """Serve on this process's stdin/stdout, keeping stray prints off the protocol."""
    protocol = sys.stdout
    server = DocsServer(bundle, server_version)
    with contextlib.redirect_stdout(sys.stderr):
        server.serve(sys.stdin, protocol)
