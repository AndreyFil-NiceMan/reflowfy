"""``scripts/gen_console_types.py``: the console's API types, from the API's OpenAPI document."""

import importlib.util
import pathlib
from types import ModuleType
from typing import Any, Dict

import pytest

SCRIPT = pathlib.Path(__file__).resolve().parents[2] / "scripts" / "gen_console_types.py"


def _generator() -> ModuleType:
    spec = importlib.util.spec_from_file_location("gen_console_types", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


gen = _generator()


def test_the_committed_types_are_what_the_api_declares() -> None:
    """A changed contract must reach the console's type check: run the generator."""
    assert gen.OUTPUT.read_text() == gen.typescript(
        gen.openapi_document()
    ), "ui/src/api/schema.ts is out of date: run `uv run python scripts/gen_console_types.py`"


def test_check_says_whether_the_file_is_current(tmp_path: pathlib.Path, monkeypatch: Any) -> None:
    out = tmp_path / "schema.ts"
    monkeypatch.setattr(gen, "OUTPUT", out)
    monkeypatch.setattr(gen, "ROOT", tmp_path)
    monkeypatch.setattr(gen, "openapi_document", lambda: {"paths": {}, "components": {}})

    assert gen.main([]) == 0
    assert gen.main(["--check"]) == 0
    out.write_text("stale")
    assert gen.main(["--check"]) == 1


@pytest.mark.parametrize(
    "schema, expected",
    [
        ({"$ref": "#/components/schemas/JobRow"}, "JobRow"),
        ({"enum": ["a", "b"]}, "'a' | 'b'"),
        ({"enum": ["a"], "anyOf": [{"type": "string"}, {"type": "null"}]}, "'a' | null"),
        ({"anyOf": [{"type": "integer"}, {"type": "null"}]}, "number | null"),
        ({"oneOf": [{"type": "string"}, {"type": "boolean"}]}, "string | boolean"),
        ({"type": "number"}, "number"),
        (
            {"type": "array", "items": {"anyOf": [{"type": "string"}, {"type": "null"}]}},
            "(string | null)[]",
        ),
        ({"type": "array"}, "unknown[]"),
        ({"type": "object"}, "Record<string, unknown>"),
        ({"type": "object", "additionalProperties": {"type": "integer"}}, "Record<string, number>"),
        ({}, "unknown"),
        ({"anyOf": []}, "never"),
    ],
)
def test_each_json_schema_has_its_typescript_type(schema: Dict[str, Any], expected: str) -> None:
    assert gen.type_of(schema) == expected


def test_a_model_is_an_interface_that_keeps_the_keys_it_does_not_name() -> None:
    document = {
        "components": {
            "schemas": {
                "Row": {
                    "type": "object",
                    "description": "A ``row``.",
                    "properties": {
                        "id": {"type": "string", "description": "Its id"},
                        "odd-name": {"type": "integer"},
                    },
                    "required": ["id"],
                },
                "Closed": {
                    "type": "object",
                    "properties": {"x": {"type": "boolean"}},
                    "additionalProperties": False,
                },
                "Alias": {"type": "string"},
            }
        },
        "paths": {
            "/rows/{id}": {
                "get": {
                    "responses": {
                        "200": {"content": {"application/json": {"schema": {"$ref": "Row"}}}}
                    }
                },
                "delete": {"responses": {"204": {}}},
                "post": {"responses": {"422": {}}},
            }
        },
    }

    text = gen.typescript(document)

    assert "/** A `row`. */\nexport interface Row {" in text
    assert (
        "  /** Its id */\n  id: string\n  'odd-name'?: number\n  [key: string]: unknown\n}" in text
    )
    assert "export interface Closed {\n  x?: boolean\n}" in text
    assert "export type Alias = string" in text
    assert "  'GET /rows/{id}': Row\n" in text
    assert "  'DELETE /rows/{id}': unknown\n" in text
    assert "  'POST /rows/{id}': unknown\n" in text


def test_the_run_routes_answer_is_among_the_schemas() -> None:
    """The per-pipeline run routes are added at startup, so their answer is added by hand."""
    assert "PipelineRunResponse" in gen.openapi_document()["components"]["schemas"]
