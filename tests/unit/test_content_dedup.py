from collections import UserDict, defaultdict

import pytest
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker
from reflowfy.store.models import Base
from reflowfy.execution.content_dedup import (
    claim_record_hashes,
    compute_record_hash,
    record_identity,
    release_record_hashes,
)
from reflowfy.store.models import ProcessedRecord


@pytest.fixture
async def session_factory():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield async_sessionmaker(engine, expire_on_commit=False)
    await engine.dispose()


def test_destination_changes_hash():
    """Same records to a different topic is new work, not a duplicate."""
    from reflowfy.destinations.kafka import kafka_destination
    from reflowfy.execution.content_dedup import destination_identity

    a = kafka_destination(bootstrap_servers="k:9092", topic="a")
    b = kafka_destination(bootstrap_servers="k:9092", topic="b")
    ha = compute_record_hash("p", {"id": 1}, destination_identity(a))
    hb = compute_record_hash("p", {"id": 1}, destination_identity(b))
    assert ha != hb
    same = kafka_destination(bootstrap_servers="k:9092", topic="a")
    assert compute_record_hash("p", {"id": 1}, destination_identity(same)) == ha


def test_two_tokens_on_one_url_are_two_destinations():
    """One API, one account per tenant: the second tenant's records used to be dropped as
    already sent. A rotated token looks the same, so its records are sent again."""
    from reflowfy.destinations.api import api_destination
    from reflowfy.execution.content_dedup import destination_identity

    a = api_destination(
        url="http://x/y",
        auth_type="bearer",
        auth_token="old",
        headers={"Authorization": "Bearer old", "X-Tenant": "t1"},
    )
    b = api_destination(
        url="http://x/y",
        auth_type="bearer",
        auth_token="new",
        headers={"Authorization": "Bearer new", "X-Tenant": "t1"},
    )
    assert destination_identity(a) != destination_identity(b)
    ident = destination_identity(a)
    assert "auth_token" not in ident["config"]
    assert ident["config"]["headers"] == {"X-Tenant": "t1"}
    assert "old" not in str(ident)  # only a hash of it


def test_a_rotated_credential_of_a_named_account_is_the_same_destination(monkeypatch):
    from reflowfy import kafka_destination, secret
    from reflowfy.destinations.api import api_destination
    from reflowfy.execution.content_dedup import destination_identity

    def kafka(user, password):
        return destination_identity(
            kafka_destination("b:9092", "t", sasl_username=user, sasl_password=password)
        )

    def basic(token):
        return destination_identity(
            api_destination("http://x/y", auth_type="basic", auth_token=token)
        )

    def named(value):
        monkeypatch.setenv("HOOK_TOKEN", value)
        return destination_identity(
            api_destination("http://x/y", auth_type="bearer", auth_token=secret("HOOK_TOKEN"))
        )

    assert kafka("ann", "old") == kafka("ann", "new") != kafka("bob", "new")
    assert basic("ann:old") == basic("ann:new") != basic("bob:new")
    assert named("old") == named("new")


def test_a_setting_that_only_contains_auth_counts():
    """``author`` was taken for a credential: the run for author 6 sent nothing after 5's."""
    from reflowfy.execution.content_dedup import destination_identity

    five, six = (destination_identity(_api([], params={"author_id": n})) for n in (5, 6))
    assert five != six
    assert five["config"]["params"] == {"author_id": 5}


@pytest.mark.parametrize(
    "key",
    [
        "Authentication",
        "X-Authentication",
        "X-OAuth",
        "oauth2",
        "httpauth",
        "AUTH",
        "authorisation",
    ],
)
def test_every_name_of_a_credential_is_kept_out(key):
    from reflowfy.core.secrets import without_secrets

    assert without_secrets({"headers": {key: "x", "author": 1, "AUTHOR_ID": 2}}) == {
        "headers": {"author": 1, "AUTHOR_ID": 2}
    }


def test_a_credential_that_is_an_object_is_not_hashed_by_its_address(caplog):
    from reflowfy.execution import content_dedup

    class Provider:
        pass

    class Named:
        def __str__(self):
            return "tenant-a"

    def identity(credential):
        made = _api([])
        made.config["token_provider"] = credential
        return content_dedup.destination_identity(made)

    content_dedup._REMARKED.clear()
    caplog.set_level("INFO", logger=content_dedup.logger.name)
    assert identity(Provider()) == identity(Provider()) != identity(Named())
    # once per process each, not per record
    assert [r.event for r in caplog.records] == [
        "dedup_account_unknown",
        "dedup_literal_credential",
    ]


def test_a_secret_with_an_auth_type_is_not_remarked_on(caplog, monkeypatch):
    """``auth_type`` was taken for a literal credential: "Use secret()", though it does."""
    from reflowfy import secret
    from reflowfy.destinations.api import api_destination
    from reflowfy.execution import content_dedup

    def identity(token, headers):
        made = api_destination("http://x/y", auth_type="bearer", auth_token=token, headers=headers)
        return content_dedup.destination_identity(made)

    monkeypatch.setenv("T", "v")
    content_dedup._REMARKED.clear()
    caplog.set_level("INFO", logger=content_dedup.logger.name)
    identity(secret("T"), {})
    assert caplog.records == []
    # What is hashed stays as it was, auth_type too: another hash sends records again.
    kept = identity(secret("T"), {"passwd": "p", "X-OAuth": "o", "Cookie": "c"})
    assert kept["config"]["headers"] == {"passwd": "p", "Cookie": "c"}
    assert kept["credential"] == "6b1a7cae26b3b2c571ccc65b1ba238db700ce608c63de30d9cdc55c960653a00"
    assert [r.event for r in caplog.records] == ["dedup_literal_credential"]  # X-OAuth


def test_credentials_in_a_list_count_too():
    from reflowfy.execution.content_dedup import destination_identity

    a, b = (destination_identity(_api([{"token": t}, 1])) for t in ("a", "b"))
    assert a != b and a["config"] == b["config"]


def test_kafka_producer_settings_do_not_change_the_identity():
    """A partitioner function hashed as its address: another hash in every process."""
    from reflowfy import kafka_destination
    from reflowfy.execution.content_dedup import destination_identity

    plain = destination_identity(kafka_destination("b:9092", "t"))
    tuned = kafka_destination("b:9092", "t", partitioner=lambda *a: 0, linger_ms=5)
    assert destination_identity(tuned) == plain


def _api(body, identity=None, url="http://s/in", params=None):
    from reflowfy.destinations.api import api_destination

    return api_destination(url=url, body=body, params=params, dedup_identity=identity)


def test_a_changing_request_body_is_new_work_by_default():
    """Safe side: a timestamp in the body makes two otherwise identical writes look
    different — a duplicate write, never a lost one."""
    from reflowfy.execution.content_dedup import destination_identity

    a = destination_identity(_api({"ts": 1, "records": [1]}))
    b = destination_identity(_api({"ts": 2, "records": [1]}))
    assert a != b


def test_a_declared_dedup_identity_replaces_the_whole_config():
    from reflowfy.execution.content_dedup import destination_identity

    a = destination_identity(_api({"ts": 1}, identity={"url": "http://s/in", "tenant": "t1"}))
    b = destination_identity(_api({"ts": 2}, identity={"url": "http://s/in", "tenant": "t1"}))
    other = destination_identity(_api({"ts": 1}, identity={"url": "http://s/in", "tenant": "t2"}))
    assert a == b  # the volatile body no longer matters
    assert a != other  # but a different declared target is still different work
    assert "ts" not in str(a)


def test_a_declared_identity_is_taken_as_written():
    from reflowfy.execution.content_dedup import destination_identity

    one = destination_identity(_api({}, identity={"url": "u", "author": "ann"}))
    two = destination_identity(_api({}, identity={"url": "u", "author": "bob"}))
    assert one != two


# --- per-record dedup -------------------------------------------------------


def test_processed_records_table_shape():
    cols = {c.name for c in ProcessedRecord.__table__.columns}
    assert cols == {"record_hash", "job_id", "created_at"}
    assert ProcessedRecord.__table__.primary_key.columns.keys() == ["record_hash"]


def _h(record, key=None, params=None, destination=None, job_params=None, pipeline="p"):
    return compute_record_hash(
        pipeline, record_identity(record, key, params or {}), destination, job_params
    )


def test_record_hash_is_a_stable_raw_digest():
    assert _h({"id": 1, "v": "x"}) == _h({"v": "x", "id": 1})
    assert len(_h({"id": 1})) == 32  # bytea, not hex
    assert _h({"id": 1, "v": "x"}) != _h({"id": 1, "v": "y"})
    assert _h({"id": 1}, pipeline="a") != _h({"id": 1}, pipeline="b")


def test_record_hash_changes_with_destination_and_account():
    from reflowfy.destinations.api import api_destination
    from reflowfy.execution.content_dedup import destination_identity

    a = destination_identity(api_destination(url="http://x/a", auth_type="bearer", auth_token="1"))
    account = destination_identity(
        api_destination(url="http://x/a", auth_type="bearer", auth_token="2")
    )
    other = destination_identity(api_destination(url="http://x/b"))
    assert _h({"id": 1}, destination=a) != _h({"id": 1}, destination=account)
    assert _h({"id": 1}, destination=a) != _h({"id": 1}, destination=other)


def test_a_field_key_ignores_the_other_fields():
    a = _h({"order_id": 7, "processed_at": "10:00"}, key="order_id")
    b = _h({"order_id": 7, "processed_at": "10:05"}, key="order_id")
    assert a == b
    assert a != _h({"order_id": 8, "processed_at": "10:00"}, key="order_id")


def test_a_missing_key_field_raises_naming_it():
    with pytest.raises(KeyError, match="dedup_key 'order_id': a record has no field 'order_id'"):
        record_identity({"id": 1}, "order_id", {})


@pytest.mark.parametrize(
    ("record", "key", "identity"),
    [
        ({"data": {"id": 7}}, "id", 7),  # a number stays one: stored hashes are of it
        ({"data": {"id": [1, 2]}}, "id", [1, 2]),
        ({"data": {"customer": {"id": 7}}}, "customer.id", 7),
        ({"customer": {"id": 7}}, "customer.id", 7),
    ],
)
def test_a_field_is_found_under_data_and_keeps_its_type(record, key, identity):
    assert record_identity(record, key, {}) == identity


@pytest.mark.parametrize("own", [1, None, "", {"a": 1}])
def test_the_records_own_field_comes_before_the_one_under_data(own):
    """As before the look under ``data``: a stored hash of this record must still match."""
    assert record_identity({"id": own, "data": {"id": 2}}, "id", {}) == own


@pytest.mark.parametrize("record", [{"data": {"x": 1}}, {"data": "id"}, {"data": None}])
def test_a_field_that_is_nowhere_still_fails(record):
    with pytest.raises(KeyError, match="dedup_key 'id': a record has no field 'id'"):
        record_identity(record, "id", {})


@pytest.mark.parametrize(
    ("record", "key"), [({"data": {"id": None}}, "id"), ({"customer": {"id": None}}, "customer.id")]
)
def test_a_null_found_elsewhere_is_no_identity(record, key):
    """Every record with one would share it, and only the first would be sent."""
    with pytest.raises(KeyError, match=f"dedup_key '{key}': a record's field '{key}' is null"):
        record_identity(record, key, {})


def test_a_mapping_of_the_authors_own_is_still_asked_itself():
    assert record_identity(UserDict({"id": 3}), "id", {}) == 3
    assert record_identity(defaultdict(int), "id", {}) == 0


def test_a_default_does_not_hide_the_field_under_data():
    """Its default is the same for every record: all but the first were dropped."""
    made = defaultdict(dict, {"data": {"id": 7}})
    assert record_identity(made, "id", {}) == 7
    assert made == {"data": {"id": 7}}  # asking a defaultdict writes the key into what is sent


def test_a_key_function_missing_a_key_names_the_function_and_the_key():
    def by_order(record, params):
        return record["order_id"]

    with pytest.raises(KeyError) as exc_info:
        record_identity({"id": 1}, by_order, {})
    assert str(exc_info.value) == (
        "dedup_key by_order: KeyError 'order_id' (a record or the params lack that key)"
    )
    with pytest.raises(KeyError, match="dedup_key <lambda>: KeyError 'x'"):
        record_identity({}, lambda record, params: record["x"], {})


def test_a_key_function_gets_the_record_and_runtime_params():
    def key(record, params):
        return (params.get("tenant"), record["order_id"])

    a = _h({"order_id": 7, "x": 1}, key=key, params={"tenant": "a"})
    b = _h({"order_id": 7, "x": 2}, key=key, params={"tenant": "a"})
    other_tenant = _h({"order_id": 7, "x": 1}, key=key, params={"tenant": "b"})
    assert a == b
    assert a != other_tenant


def test_job_params_count_but_slice_params_do_not():
    """The same rows for another tenant (reflowfy.job(rows, tenant=...)) are new work,
    but overlapping slices — the same record under different pushed_records — dedup."""
    assert _h({"id": 1}, job_params={"tenant": "a"}) != _h({"id": 1}, job_params={"tenant": "b"})
    assert _h({"id": 1}, job_params={"pushed_records": [1, 2], "records": [1, 2, 3]}) == _h(
        {"id": 1}
    )
    assert _h({"id": 1}, job_params={}) == _h({"id": 1})


async def test_a_second_job_wins_only_the_new_records(session_factory):
    first = [_h({"id": i}) for i in range(1, 101)]
    second = [_h({"id": i}) for i in range(50, 151)]
    assert await claim_record_hashes(session_factory, first, "job-a") == set(first)
    won = await claim_record_hashes(session_factory, second, "job-b")
    assert won == {_h({"id": i}) for i in range(101, 151)}


async def test_a_job_rewins_its_own_claims(session_factory):
    """A job re-run after its worker died must not be a duplicate of itself."""
    hashes = [_h({"id": 1}), _h({"id": 2})]
    assert await claim_record_hashes(session_factory, hashes, "job1") == set(hashes)
    assert await claim_record_hashes(session_factory, hashes, "job1") == set(hashes)
    assert await claim_record_hashes(session_factory, hashes, "job2") == set()


async def test_release_frees_only_own_claims(session_factory):
    mine, theirs = _h({"id": 1}), _h({"id": 2})
    await claim_record_hashes(session_factory, [mine], "job1")
    await claim_record_hashes(session_factory, [theirs], "job2")
    await release_record_hashes(session_factory, [mine, theirs], "job1", None)
    assert await claim_record_hashes(session_factory, [mine, theirs], "job3") == {mine}


async def test_claims_are_chunked(session_factory, monkeypatch):
    from reflowfy.execution import content_dedup

    monkeypatch.setattr(content_dedup, "CLAIM_CHUNK_SIZE", 7)
    hashes = [_h({"id": i}) for i in range(30)]
    assert await claim_record_hashes(session_factory, hashes + hashes[:3], "j") == set(hashes)
    assert await claim_record_hashes(session_factory, hashes, "other") == set()
    await release_record_hashes(session_factory, hashes, "j", None)
    assert await claim_record_hashes(session_factory, hashes, "other") == set(hashes)
    assert await claim_record_hashes(session_factory, [], "j") == set()
