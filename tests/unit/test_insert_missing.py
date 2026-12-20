"""``insert_missing``: a row created on first use, without the read-then-insert race.

The drive loop and ``PATCH /executions/{id}/rate-limit`` both create a run's token bucket
when missing; read first, both found it missing and the second insert failed on the
primary key (a 500 from the PATCH). Now the second insert is a no-op.
"""

from datetime import datetime
from types import SimpleNamespace
from typing import Any, List, cast

from sqlalchemy import create_engine
from sqlalchemy.dialects import postgresql
from sqlalchemy.orm import Session, sessionmaker

from reflowfy.reflow_manager.rate_limiter import RateLimiter
from reflowfy.store.insert_missing import insert_missing
from reflowfy.store.models import Base, RateLimitState

T0 = datetime(2026, 12, 20, 12, 0, 0)


def _sessions(tmp_path) -> sessionmaker[Session]:
    engine = create_engine(f"sqlite:///{tmp_path}/insert.db")
    Base.metadata.create_all(engine)
    return sessionmaker(bind=engine)


def _row(key: str, tokens: float) -> dict:
    return {
        "pipeline_name": key,
        "tokens": tokens,
        "max_tokens": 5.0,
        "refill_rate": 1.0,
        "last_update": T0,
    }


def test_the_first_insert_makes_the_row_and_a_second_leaves_it(tmp_path) -> None:
    make = _sessions(tmp_path)
    with make() as db:
        assert insert_missing(db, RateLimitState, _row("p:1", 1.0), "pipeline_name") is True
        db.commit()
    with make() as db:
        assert insert_missing(db, RateLimitState, _row("p:1", 4.0), "pipeline_name") is False
        db.commit()
        [state] = db.query(RateLimitState).all()
        assert state.tokens == 1.0


def test_postgres_gets_its_own_on_conflict_clause() -> None:
    sent: List[Any] = []
    db = SimpleNamespace(
        get_bind=lambda: SimpleNamespace(dialect=postgresql.dialect()),
        execute=lambda stmt: sent.append(stmt),
    )

    assert insert_missing(cast(Any, db), RateLimitState, _row("p:1", 1.0), "pipeline_name") is False
    sql = str(sent[0].compile(dialect=postgresql.dialect()))
    assert "ON CONFLICT (pipeline_name) DO NOTHING" in sql


def test_a_rate_change_after_another_session_made_the_bucket_updates_it(tmp_path) -> None:
    make = _sessions(tmp_path)
    with make() as loop:  # the drive loop made the bucket first
        RateLimiter(loop).set_bucket_rate("p:1", 60)
    with make() as patch:  # PATCH …/rate-limit: no insert, the rate moves
        RateLimiter(patch).set_bucket_rate("p:1", 600)
    with make() as db:
        [state] = db.query(RateLimitState).all()
        assert state.refill_rate == 10.0 and state.max_tokens == 10.0


def test_a_bucket_made_meanwhile_is_read_not_inserted_again(tmp_path) -> None:
    make = _sessions(tmp_path)
    with make() as other:
        RateLimiter(other).set_bucket_rate("p:1", 120)
    with make() as db:
        state = RateLimiter(db)._get_or_create_state("p:1", 60)
        assert state.refill_rate == 2.0  # kept: only set_bucket_rate changes a rate
