"""Whether ``CLICKHOUSE_URL`` reaches one shard (``analytics.one_shard``), on a fake
ClickHouse whose connections reach several servers in turn."""

from typing import Any, List

import pytest

from analytics_support import FakeClickHouse, Server, settings
from reflowfy.analytics import one_shard, schema
from reflowfy.analytics.one_shard import CONNECTIONS, Look, look


def behind(*servers: Server, cluster: str = "") -> FakeClickHouse:
    client = FakeClickHouse()
    schema.init(client, settings(cluster=cluster))
    client.servers = list(servers)
    return client


def of(shard: str, replica: str, **given: Any) -> Server:
    return Server(f"{shard}-{replica}", {"shard": shard, "replica": replica}, **given)


def found(client: FakeClickHouse) -> Look:
    return look(client, settings(), CONNECTIONS)


def test_two_servers_with_tables_of_their_own_are_split() -> None:
    split = found(behind(Server("a"), Server("b")))
    assert split == Look(2, ["host-a", "host-b"])
    assert "(host-a, host-b)" in split.problem() and "replicas of one shard" in split.problem()


def test_a_server_beside_one_that_has_no_table_is_split() -> None:
    assert found(behind(Server("a"), Server("b", engine=""))).split_over == ["host-a", "host-b"]


def test_one_server_is_asked_over_new_connections_and_is_not_split() -> None:
    client = behind(Server("a"))
    assert found(client) == Look(CONNECTIONS, [])
    assert client.connections == CONNECTIONS


def test_the_replicas_of_one_shard_are_not_split() -> None:
    assert found(behind(of("1", "a"), of("1", "b"), cluster="c")) == Look(CONNECTIONS, [])


def test_two_shards_are_split() -> None:
    client = behind(of("1", "a"), of("1", "b"), of("2", "a"), cluster="c")
    assert "host-2-a" in found(client).split_over


def test_two_installations_that_name_their_replica_alike_are_split() -> None:
    """Each has a Keeper of its own, so the same path is not the same table."""
    one, other = of("1", "a"), of("1", "a")
    other.uuid = "other"
    assert found(behind(one, other, cluster="c")).split_over == ["host-1-a", "host-other"]


DEFAULT_PATH = "ReplicatedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', s)"


def test_the_default_keeper_path_is_compared_too() -> None:
    """A Replicated database's tables are made so; no server has a macro named uuid."""
    one, same, other = (of(s, r, engine=DEFAULT_PATH) for s, r in ("1a", "1b", "2a"))
    assert found(behind(one, same)) == Look(CONNECTIONS, [])
    assert found(behind(one, other)).split_over == ["host-1-a", "host-2-a"]
    same.table_uuid = "t2"  # a table of the same name, made on its own
    assert found(behind(one, same)).split_over == ["host-1-a", "host-1-b"]


@pytest.mark.parametrize(
    "engines",
    [
        ["", ""],  # no history yet
        ["SharedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', s)"] * 2,
        ["Distributed('c', 'rf', 'executions_local')"] * 2,
        ["ReplicatedReplacingMergeTree('/t/1', 'a', s)", ""],  # a replica without its table yet
    ],
)
def test_servers_that_may_hold_the_same_rows_are_not_called_split(engines: List[str]) -> None:
    client = behind(*(Server(f"s{n}", engine=engine) for n, engine in enumerate(engines)))
    assert found(client) == Look(CONNECTIONS, [])


def test_a_query_that_fails_is_not_a_split() -> None:
    client = behind(Server("a"), Server("b"))
    client.fail_queries = PermissionError("denied to SECRETUSER")
    assert found(client) == Look(0, [], "PermissionError")


def test_a_known_split_takes_more_connections_to_clear() -> None:
    assert one_shard.CONNECTIONS_TO_CLEAR > CONNECTIONS
