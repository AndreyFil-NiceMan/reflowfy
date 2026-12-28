"""secret("ENV") references, the literal-secret warning and redaction of job payloads."""

import copy
import json
import logging
import pickle
import time
from typing import Any, Dict, Iterator

import pytest

from reflowfy.core.record_steps import count_skip_reason
from reflowfy.core import secrets as secrets_module
from reflowfy.core.secrets import (
    REDACTED,
    SecretError,
    SecretRef,
    decode_secret_refs,
    encode_secret_refs,
    is_sensitive_key,
    literal_secret_fields,
    mask_error_text,
    mask_url_password,
    mask_url_passwords_in_text,
    redact_config,
    secret,
)
from reflowfy.factories.source_factory import SourceFactory
from reflowfy.reflow_manager.pipeline_runner import build_job_payload
from reflowfy.reflow_manager.redaction import redact_job_payload, redact_row
from reflowfy.sources.api import IDBasedAPISource
from reflowfy.sources.elastic import ElasticSource
from reflowfy.sources.s3 import S3Source
from reflowfy.sources.sql import SqlSource

LOGGER = "reflowfy.factories.source_factory"


@pytest.fixture(autouse=True)
def capture_reflowfy_logs(caplog: pytest.LogCaptureFixture) -> Iterator[None]:
    """setup_logging() in other tests stops "reflowfy" propagating to caplog's root handler."""
    logger = logging.getLogger("reflowfy")
    attach = not logger.propagate
    if attach:
        logger.addHandler(caplog.handler)
    yield
    if attach:
        logger.removeHandler(caplog.handler)


@pytest.fixture(autouse=True)
def fresh_warnings(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(SourceFactory, "_warned_literal", set())


class TestSecretRef:
    def test_reads_the_environment(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DB_PW", "hunter2")
        ref = secret("DB_PW")
        assert ref == "hunter2" and isinstance(ref, str)
        assert ref.env_name == "DB_PW"
        assert repr(ref) == "secret('DB_PW')"
        assert "hunter2" not in repr({"password": ref})

    def test_missing_variable_fails_naming_it(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv("NOPE_PW", raising=False)
        with pytest.raises(SecretError, match="environment variable NOPE_PW is not set"):
            secret("NOPE_PW")
        assert "NOPE_PW is not set" in str(SecretError("NOPE_PW is not set"))

    def test_copy_and_pickle_keep_the_name(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DB_PW", "hunter2")
        ref = secret("DB_PW")
        for clone in (copy.deepcopy(ref), pickle.loads(pickle.dumps(ref))):
            assert isinstance(clone, SecretRef)
            assert clone == "hunter2" and clone.env_name == "DB_PW"

    def test_encode_and_decode(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("ES_PW", "pw")
        config = {"auth": ("user", secret("ES_PW")), "nested": {"k": [secret("ES_PW")]}, "n": 1}
        wire = encode_secret_refs(config)
        assert wire == {
            "auth": ["user", {"$secret": "ES_PW"}],
            "nested": {"k": [{"$secret": "ES_PW"}]},
            "n": 1,
        }
        assert "pw" not in json.dumps(wire)
        monkeypatch.setenv("ES_PW", "worker-pw")  # the worker's own environment
        back = decode_secret_refs(wire)
        assert back["auth"] == ["user", "worker-pw"]
        assert isinstance(back["nested"]["k"][0], SecretRef)


class TestTheWalkOverRecords:
    """A job's config can hold its records, so both ways run over every field of them."""

    RECORDS = [{"id": i, "a": "x", "n": None, "tags": ["t", 1.5, True]} for i in range(10)]

    def test_decoding_calls_itself_for_containers_only(self, monkeypatch):
        calls = []
        real = secrets_module.decode_secret_refs
        monkeypatch.setattr(
            secrets_module, "decode_secret_refs", lambda value: calls.append(value) or real(value)
        )
        decoded = secrets_module.decode_secret_refs({"records": self.RECORDS, "size": 5})
        assert decoded == {"records": self.RECORDS, "size": 5}
        assert decoded["records"][0] is not self.RECORDS[0]  # a copy, as before
        assert len(calls) == 2 + 2 * len(self.RECORDS)

    def test_only_a_dict_of_one_key_is_looked_at_as_a_marker(self, monkeypatch):
        looked = []
        real = secrets_module._is_marker
        monkeypatch.setattr(
            secrets_module, "_is_marker", lambda value: looked.append(value) or real(value)
        )
        assert encode_secret_refs({"records": self.RECORDS, "one": {"k": 1}})["one"] == {"k": 1}
        assert decode_secret_refs({"records": self.RECORDS, "one": {"k": 1}})["one"] == {"k": 1}
        assert looked == [{"k": 1}, {"k": 1}]

    @pytest.mark.parametrize(
        "value",
        [
            {"$secret": "HOME"},
            {"$secret": 5},
            {"$secret": "HOME", "other": 1},
            {"$literal": None},
            {"$literal": ["{{ x }}", {"$secret": "HOME"}]},
            {"$literal": 1, "other": {"$literal": 1}},
            {1: {"$secret": "HOME"}},
            {},
            [],
        ],
    )
    def test_data_that_looks_like_a_marker_comes_back_as_it_was(self, value):
        assert decode_secret_refs(encode_secret_refs([value, {"in": value}])) == [
            value,
            {"in": value},
        ]


class TestSourceRoundTrip:
    def test_only_the_name_is_serialized_and_the_worker_resolves_it(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("ORDERS_DB_URL", "sqlite:///manager.db")
        src = SqlSource(connection_url=secret("ORDERS_DB_URL"), query="SELECT 1")
        payload = build_job_payload("e", "j", "orders", src, metadata={})
        assert payload["source"]["config"]["connection_url"] == {"$secret": "ORDERS_DB_URL"}

        monkeypatch.setenv("ORDERS_DB_URL", "sqlite:///worker.db")
        rebuilt = SourceFactory.create(payload["source"]["type"], payload["source"]["config"])
        assert rebuilt.config["connection_url"] == "sqlite:///worker.db"

    def test_missing_on_the_worker_fails_the_rebuild(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv("GONE_URL", raising=False)
        with pytest.raises(SecretError, match="GONE_URL"):
            SourceFactory.create(
                "SqlSource", {"connection_url": {"$secret": "GONE_URL"}, "query": "SELECT 1"}
            )

    def test_split_keeps_the_reference(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("API_TOKEN_X", "tok")
        src = IDBasedAPISource(
            base_url="http://h",
            endpoint_template="/u/{id}",
            ids=[1, 2, 3],
            batch_size=2,
            auth_type="bearer",
            auth_token=secret("API_TOKEN_X"),
        )
        for sub in src.split({}):
            wire = SourceFactory.serialize(sub)
            assert wire["config"]["auth_token"] == {"$secret": "API_TOKEN_X"}


class TestLiteralWarning:
    def _warnings(self, caplog: pytest.LogCaptureFixture) -> list[Dict[str, Any]]:
        return [
            r.__dict__
            for r in caplog.records
            if r.__dict__.get("event") == "literal_secret_serialized"
        ]

    def test_warns_once_per_pipeline_and_field(self, caplog: pytest.LogCaptureFixture) -> None:
        src = SqlSource(connection_url="postgresql://u:pw@h/db", query="SELECT 1")
        with caplog.at_level(logging.WARNING, logger=LOGGER):
            for _ in range(3):
                SourceFactory.serialize(src, pipeline_name="a")
            SourceFactory.serialize(src, pipeline_name="b")
        warned = self._warnings(caplog)
        assert [(w["pipeline_name"], w["field"]) for w in warned] == [
            ("a", "connection_url"),
            ("b", "connection_url"),
        ]
        assert all("pw" not in w["msg"] % w["args"] for w in warned)

    def test_no_warning_for_references_or_urls_without_a_password(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        monkeypatch.setenv("DB_URL", "postgresql://u:pw@h/db")
        with caplog.at_level(logging.WARNING, logger=LOGGER):
            SourceFactory.serialize(SqlSource(connection_url=secret("DB_URL"), query="SELECT 1"))
            SourceFactory.serialize(SqlSource(connection_url="sqlite://", query="SELECT 1"))
        assert self._warnings(caplog) == []

    def test_credential_named_and_declared_fields(self, caplog: pytest.LogCaptureFixture) -> None:
        with caplog.at_level(logging.WARNING, logger=LOGGER):
            SourceFactory.serialize(
                IDBasedAPISource(
                    base_url="http://h",
                    endpoint_template="/x",
                    headers={"Authorization": "Bearer abc", "Accept": "json"},
                    auth_token="tok",
                ),
                pipeline_name="p",
            )
        assert sorted(w["field"] for w in self._warnings(caplog)) == ["auth_token", "headers"]


class TestRedaction:
    def test_url_password(self) -> None:
        assert mask_url_password("postgresql://u:pw@h:5432/db?x=1") == (
            f"postgresql://u:{REDACTED}@h:5432/db?x=1"
        )
        assert mask_url_password("http://h/path") == "http://h/path"
        assert mask_url_password("plain") == "plain"

    @pytest.mark.parametrize(
        "key",
        [
            "password",
            "sasl_password",
            "aws_secret_access_key",
            "auth_token",
            "X-Api-Key",
            "Authorization",
            "auth",
            "private_key",
            "Cookie",
        ],
    )
    def test_sensitive_keys(self, key: str) -> None:
        assert is_sensitive_key(key)

    @pytest.mark.parametrize("key", ["auth_type", "author", "id", "batch_size", 3])
    def test_ordinary_keys(self, key: Any) -> None:
        assert not is_sensitive_key(key)

    def test_each_builtin_source(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("S3_SECRET", "s3pw")
        cases = [
            (
                SqlSource(connection_url="postgresql://u:pw@h/db", query="SELECT 1"),
                {"connection_url": f"postgresql://u:{REDACTED}@h/db"},
            ),
            (
                ElasticSource(
                    url="https://u:pw@es:9200", index="i", base_query={}, auth=("e", "pw")
                ),
                {"url": f"https://u:{REDACTED}@es:9200", "auth": ["e", REDACTED]},
            ),
            (
                S3Source(bucket="b", aws_access_key_id="AK", aws_secret_access_key="sk"),
                {"aws_secret_access_key": REDACTED, "aws_access_key_id": "AK"},
            ),
            (
                S3Source(bucket="b", aws_secret_access_key=secret("S3_SECRET")),
                {"aws_secret_access_key": {"$secret": "S3_SECRET"}},
            ),
            (
                IDBasedAPISource(
                    base_url="http://h",
                    endpoint_template="/x",
                    headers={"Authorization": "Bearer abc", "Accept": "json"},
                    auth_token="tok",
                    params={"api_key": "k", "page": 1},
                ),
                {
                    "auth_token": REDACTED,
                    "headers": {"Authorization": REDACTED, "Accept": "json"},
                    "params": {"api_key": REDACTED, "page": 1},
                },
            ),
        ]
        for src, expected in cases:
            redacted = SourceFactory.redact(SourceFactory.serialize(src))
            for key, value in expected.items():
                assert redacted["config"][key] == value, (type(src).__name__, key)

    def test_declared_field_shapes(self) -> None:
        fields = ("cred",)
        assert redact_config({"cred": None}, fields) == {"cred": None}
        assert redact_config({"cred": ""}, fields) == {"cred": ""}
        assert redact_config({"cred": 42}, fields) == {"cred": REDACTED}
        assert redact_config({"cred": ["a", "b", "c"]}, fields) == {
            "cred": [REDACTED, REDACTED, REDACTED]
        }
        assert redact_config({"cred": "http://plain/url"}, fields) == {"cred": "http://plain/url"}
        assert redact_config([{"password": "x"}], ()) == [{"password": REDACTED}]
        # a reference is only a variable name, wherever it sits
        assert redact_config({"opts": {"$secret": "E"}}, ()) == {"opts": {"$secret": "E"}}

    @pytest.mark.parametrize("key", ["api_keys", "tokens", "auth_tokens", "Password"])
    def test_two_secrets_are_not_a_login(self, key: str) -> None:
        # Any pair was read as (username, password): two api_keys showed the first one.
        assert redact_config({key: ["live-1", "live-2"]}) == {key: [REDACTED, REDACTED]}
        assert redact_config({"cred": {key: ("live-1", "live-2")}}, ("cred",)) == {
            "cred": {key: [REDACTED, REDACTED]}
        }

    @pytest.mark.parametrize("key", ["auth", "basic_auth", "HTTP_AUTH"])
    def test_a_login_keeps_its_username(self, key: str) -> None:
        assert redact_config({"es": {key: ("bob", "pw")}}) == {"es": {key: ["bob", REDACTED]}}

    def test_a_declared_mapping_hides_every_value_but_a_public_headers(self) -> None:
        # Only credential-named keys used to be hidden: a literal X-Key header of an
        # id_based_api_source was shown by every route returning the job.
        headers = {
            "X-Key": "hdr-888",
            "Accept": "application/json",
            "content_type": "text/plain",
            "X-Ref": {"$secret": "E"},
            "X-Count": 3,
        }
        assert redact_config({"headers": headers}, ("headers",)) == {
            "headers": {
                "X-Key": REDACTED,
                "Accept": "application/json",
                "content_type": "text/plain",
                "X-Ref": {"$secret": "E"},
                "X-Count": REDACTED,
            }
        }
        # Not declared: only credential-named keys, as before.
        assert redact_config({"headers": {"X-Key": "k"}}, ()) == {"headers": {"X-Key": "k"}}

    def test_a_literal_header_warns_and_a_public_one_does_not(self) -> None:
        assert literal_secret_fields({"headers": {"X-Key": "k"}}, ("headers",)) == ["headers"]
        assert literal_secret_fields({"headers": {"Accept": "json"}}, ("headers",)) == []

    def test_id_based_api_source_headers_are_hidden_in_a_job_row(self) -> None:
        source = IDBasedAPISource(
            base_url="http://h", endpoint_template="/u/{id}", headers={"X-Key": "hdr-888"}
        )
        row = {"job_payload": {"source": SourceFactory.serialize(source)}}
        shown = redact_row(row)["job_payload"]["source"]["config"]["headers"]
        assert shown == {"X-Key": REDACTED}

    def test_literal_secret_fields(self) -> None:
        config = {"password": "x", "url": "http://u:p@h", "ref": {"$secret": "E"}, "n": 1}
        assert literal_secret_fields(config, ("ref",)) == ["password", "url"]

    def test_job_payload(self) -> None:
        payload = {
            "schema_version": 2,
            "source": {
                "type": "SqlSource",
                "config": {"connection_url": "postgresql://u:pw@h/db", "query": "SELECT 1"},
            },
            "metadata": {"runtime_params": {"api_token": "t", "day": "2026-01-01"}},
        }
        redacted = redact_job_payload(payload)
        assert list(redacted) == list(payload)
        assert redacted["source"]["config"]["connection_url"].endswith(f"u:{REDACTED}@h/db")
        assert redacted["metadata"]["runtime_params"] == {
            "api_token": REDACTED,
            "day": "2026-01-01",
        }
        assert payload["metadata"]["runtime_params"]["api_token"] == "t"  # not mutated

    def test_unknown_source_type_and_odd_payloads(self) -> None:
        payload = {"source": {"type": "Gone", "config": {"password": "x", "k": "v"}}}
        assert redact_job_payload(payload)["source"]["config"] == {"password": REDACTED, "k": "v"}
        assert redact_job_payload({"source": "text"}) == {"source": "text"}
        assert redact_job_payload(None) is None
        assert redact_job_payload(["http://u:p@h"]) == [f"http://u:{REDACTED}@h"]

    def test_row(self) -> None:
        row = {"id": 1, "job_payload": {"password": "x"}, "runtime_params": {"token": "y"}}
        assert redact_row(row) == {
            "id": 1,
            "job_payload": {"password": REDACTED},
            "runtime_params": {"token": REDACTED},
        }
        assert redact_row({"id": 1}) == {"id": 1}


class TestCredentialsInUrlQueries:
    """``api_destination(url="…?key=K")`` showed K in reflowfy test and in reprs."""

    @pytest.mark.parametrize(
        "url, shown",
        [
            ("http://h/unauth/?key=Q999", "http://h/unauth/?key=***"),
            ("https://u:p@h/x?token=t&n=1#f", "https://u:***@h/x?token=***&n=1#f"),
            ("https://h/x?keyboard=1&sig=a%3D", "https://h/x?keyboard=1&sig=***"),
            ("https://h/x?api_key=k&flag", "https://h/x?api_key=***&flag"),
            ("https://h/x", "https://h/x"),
            ("plain text ?key=1", "plain text ?key=1"),
        ],
    )
    def test_mask_url_password_masks_query_credentials(self, url, shown):
        from reflowfy.core.secrets import mask_url_password

        assert mask_url_password(url) == shown

    def test_a_destination_repr_hides_a_query_key(self):
        from reflowfy.destinations.api import api_destination

        dest = api_destination(url="https://api.example/in?key=QUERYKEY999&v=2")
        assert "QUERYKEY999" not in repr(dest)
        assert "v=2" in repr(dest)

    def test_the_access_log_masks_short_query_keys_too(self):
        from reflowfy.observability.access_log import redact_path

        assert redact_path("/run?key=abc&n=1") == "/run?key=***&n=1"


class TestQueryCredentialsInFreeText:
    """An error message or traceback quoting a request URL (httpx does) hides the
    query's credential values too, not only a URL password."""

    @pytest.mark.parametrize(
        ("text", "expected"),
        [
            (
                "Client error '401' for url 'https://h/x?api_key=abc&page=2'\nnext",
                "Client error '401' for url 'https://h/x?api_key=***&page=2'\nnext",
            ),
            (
                "failed (https://u:pw@h/x?token=t#frag) done",
                "failed (https://u:***@h/x?token=***#frag) done",
            ),
            ("http://h/x?q=1 ok", "http://h/x?q=1 ok"),
            ("no url here ? key=1", "no url here ? key=1"),
        ],
    )
    def test_masked(self, text: str, expected: str) -> None:
        from reflowfy.core.secrets import mask_url_passwords_in_text

        assert mask_url_passwords_in_text(text) == expected


_PG_CAST_ERROR = (
    "(psycopg2.errors.InvalidTextRepresentation) invalid input syntax for type integer: "
    '"jane.doe-7731@example.com"\n'
    "LINE 1: ...) AS nulls FROM (SELECT id FROM orders WHERE id = 'jane.doe-...\n"
    "                                                             ^\n"
    "\n"
    "[SQL: SELECT id FROM orders WHERE id = %(reflowfy_p0)s::int]\n"
    "[parameters: {'reflowfy_p0': 'jane.doe-7731@example.com'}]"
)


@pytest.mark.parametrize(
    "text",
    ["x" * 200_000 + " ?", "a1" * 100_000 + "://h?", "a://" * 50_000 + " ?", "u" * 200_000 + "@?"],
    ids=["a token", "a scheme", "many schemes", "a login"],
)
def test_a_long_text_is_masked_at_once(text):
    # 100,000 letters and a `?` took 6.6 s, with every other thread of the manager waiting.
    started = time.process_time()
    mask_url_passwords_in_text(text)
    assert time.process_time() - started < 1.5


@pytest.mark.parametrize(
    "text, shown",
    [
        ("failed...postgresql://u:pw@h/x", "failed...postgresql://u:***@h/x"),
        ("tried ...postgresql://u:pw@h/x", "tried ...postgresql://u:***@h/x"),
        ("tried ...https://h/x?token=pw now", "tried ...https://h/x?token=*** now"),
        ("url=https://h/x?token=pw", "url=https://h/x?token=***"),
        ("why?://x ?", "why?://x ?"),
    ],
)
def test_a_url_right_after_other_text_is_masked(text, shown):
    assert mask_url_passwords_in_text(text) == shown


def test_a_reason_to_skip_is_served_without_a_password():
    reason = "down: postgresql://u:SEKRET1@h/x"
    stats = {"skip_reason": reason, "record_skip_reasons": {reason: 2}, "records_input": 3}
    shown = redact_row({"stats": stats})["stats"]
    assert "SEKRET1" not in str(shown) and shown["records_input"] == 3
    assert list(shown["record_skip_reasons"].values()) == [2]


def test_reasons_that_become_the_same_are_added_up():
    url = "rejected https://api/me?token="
    step = {"name": "s", "skip_reasons": {url + "A": 2, url + "B": 3, "old": 1}}
    shown = redact_row({"stats": {"steps": [step]}})["stats"]["steps"][0]["skip_reasons"]
    assert shown == {url + "***": 5, "old": 1}


def test_a_reason_is_masked_before_it_is_cut():
    reasons: Dict[str, int] = {}
    for password in ("SEKRET1verylong", "SEKRET2verylong"):
        count_skip_reason(reasons, "x" * 170 + f" postgresql://u:{password}@h/x")
    [(reason, times)] = reasons.items()
    assert times == 2 and reason.endswith("postgresql://u:***@h/x")


@pytest.mark.parametrize("text", ["[parameters: ", "invalid input syntax for type "])
def test_an_error_that_repeats_itself_is_masked_at_once(text):
    # 260 KB of it as a pipeline's name held the manager for 16 s.
    started = time.process_time()
    assert mask_error_text(text * 20_000) == text * 20_000
    assert time.process_time() - started < 1.5


@pytest.mark.parametrize(
    "text",
    [
        'value "SEKRET1" is out of range for type integer',
        'date/time field value out of range: "SEKRET1"',
        'malformed array literal: "SEKRET1"',
        "a\n[parameters: ('SEKRET1',)]\nb\n[parameters: ('SEKRET1',)]",
    ],
)
def test_the_value_a_database_quotes_is_left_out(text):
    shown = mask_error_text(text) or ""
    assert "SEKRET1" not in shown and shown


def test_error_text_drops_the_values_a_database_error_quotes():
    # PostgreSQL's LINE context repeated the start of the bound value ("jane.doe-...").
    text = mask_error_text(_PG_CAST_ERROR) or ""
    assert "jane" not in text and "LINE 1" not in text and "^" not in text
    assert "[SQL: SELECT id FROM orders WHERE id = %(reflowfy_p0)s::int]" in text
    assert mask_error_text("see [x] and LINE of text") == "see [x] and LINE of text"


def test_a_jobs_stats_error_and_error_history_are_served_masked():
    # error_message was masked, but /executions/{id}/jobs served stats.error as stored.
    from reflowfy.reflow_manager.redaction import redact_row

    url = "postgresql://u:SEKRET1@db/x"
    row = redact_row(
        {"stats": {"error": url, "error_history": [{"type": "E", "message": url}, "x"], "n": 1}}
    )
    masked = "postgresql://u:***@db/x"
    assert row["stats"] == {
        "error": masked,
        "error_history": [{"type": "E", "message": masked}, "x"],
        "n": 1,
    }


def test_a_stored_traceback_is_served_without_bound_values():
    # error_message was cleaned, but /errors and /jobs served error_traceback as stored.
    from reflowfy.reflow_manager.redaction import redact_row

    row = redact_row(
        {"error_traceback": f"Traceback ...\n{_PG_CAST_ERROR}\npostgresql://u:pw@h/db"}
    )
    assert "jane" not in row["error_traceback"] and "pw@" not in row["error_traceback"]
