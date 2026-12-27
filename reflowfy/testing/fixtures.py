"""Fixtures: one real run of a pipeline, saved to a file a test replays offline.

``reflowfy test <pipeline> --save-fixture tests/fixtures/x.json`` runs the pipeline
against its real source and writes down three things:

- **the input**: the params, and the records each job fetched;
- **what the outside world answered** while the steps ran: HTTP responses, the
  records of sources a step fetched from itself, and the output of any frozen step;
- **the expected output**: what would be sent, what was skipped and why.

Replaying it (``run_fixture``, the pytest plugin, ``reflowfy test --fixture``) feeds
the saved input back through the pipeline with the saved answers and compares.
Nothing is fetched and nothing is sent, so the test keeps passing after the source
has dropped the data. Only recording ever touches a real system.

The expected output is not taken from the recording run: it is computed by
replaying the fixture as it will be saved (after ``--redact``), so the input, the
answers and the expectation always agree with each other.
"""

import copy
import json
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union, cast

import reflowfy
from reflowfy.core.authoring_checks import refuse_unplannable
from reflowfy.core.exceptions import failure_type
from reflowfy.core.record_steps import MAX_SKIP_REASON_LENGTH
from reflowfy.core.runtime_params import FRAMEWORK_KEYS
from reflowfy.core.serialization import to_json_safe
from reflowfy.core.secrets import (
    is_sensitive_key,
    mask_url_passwords_in,
    mask_url_passwords_in_text,
    redact_config,
)
from reflowfy.execution.content_dedup import destination_identity
from reflowfy.execution.job_runner import job
from reflowfy.testing.cassette import FixtureError, Session, UnmockedCallError, activate
from reflowfy.testing.diff import REDACTED, diff_values, redact, summarize, without_fields
from reflowfy.testing.result import JobResult, PipelineResult
from reflowfy.testing.runner import (
    PipelineRef,
    StepHooks,
    execute,
    private_copy,
    refuse_undeclared,
    resolve_pipeline,
    starting_params,
)

FIXTURE_VERSION = 1

_HALF_URL = re.compile(r"://\S*\Z")

# The FRAMEWORK_KEYS that differ from run to run. A fixture keeps the recorded values and a
# replay runs with them, so a step that stamps `execution_id` into its records
# produces the same records every time.
_CONTEXT_KEYS = ("execution_id", "batch_id", "created_at")


@dataclass
class PipelineFixture:
    """A recorded run. See the module docstring for what each part is for."""

    pipeline: str
    params: Dict[str, Any] = field(default_factory=lambda: {})
    context: Dict[str, Any] = field(default_factory=lambda: {})
    """``execution_id``, ``batch_id`` and ``created_at`` of the recorded run; a
    replay runs with the same ones."""
    jobs: List[List[Any]] = field(default_factory=lambda: [])
    """The records each job fetched, before any transformation."""
    job_params: List[Dict[str, Any]] = field(default_factory=lambda: [])
    """The params the plan attached to each job (``job(...)``, ``pushed_records``)."""
    http: List[Dict[str, Any]] = field(default_factory=lambda: [])
    source_calls: List[Dict[str, Any]] = field(default_factory=lambda: [])
    step_outputs: Dict[str, List[Any]] = field(default_factory=lambda: {})
    """Frozen step (``name``, ``name#2`` for its second use in the chain, …) -> its output
    per job (``None`` where it did not run)."""
    step_params: Dict[str, List[Any]] = field(default_factory=lambda: {})
    """The same keys -> what the step wrote to ``runtime_params``, per job."""
    step_origins: Dict[str, List[Any]] = field(default_factory=lambda: {})
    """The same keys -> which of the job's records (from 0) each record of the output came
    from, per job. Only for a pipeline with an ``on_error="keep"`` step."""
    frozen_steps: List[str] = field(default_factory=lambda: [])
    expected: Dict[str, Any] = field(default_factory=lambda: {})
    ignore: List[str] = field(default_factory=lambda: [])
    redacted: List[str] = field(default_factory=lambda: [])
    recorded_at: str = ""
    reflowfy_version: str = ""
    path: Optional[Path] = None
    notes: List[str] = field(default_factory=lambda: [])
    """What to look at before committing a file just recorded (not saved in it)."""

    def to_dict(self) -> Dict[str, Any]:
        """The file's content, in the order a person reads it."""
        return {
            "reflowfy_fixture": FIXTURE_VERSION,
            "pipeline": self.pipeline,
            "reflowfy_version": self.reflowfy_version,
            "recorded_at": self.recorded_at,
            "params": self.params,
            "context": self.context,
            "jobs": self.jobs,
            "job_params": self.job_params,
            "http": self.http,
            "source_calls": self.source_calls,
            "step_outputs": self.step_outputs,
            "step_params": self.step_params,
            **({"step_origins": self.step_origins} if self.step_origins else {}),
            "frozen_steps": self.frozen_steps,
            "expected": self.expected,
            "ignore": self.ignore,
            "redacted": self.redacted,
        }

    def save(self, path: Union[str, Path, None] = None) -> Path:
        """Write the fixture as JSON (to ``path``, or back to where it was loaded from)."""
        target = Path(path) if path is not None else self.path
        if target is None:
            raise FixtureError("this fixture has no path yet: pass one to save()")
        target.parent.mkdir(parents=True, exist_ok=True)
        text = json.dumps(self.to_dict(), indent=2, ensure_ascii=False, default=str)
        target.write_text(text + "\n", encoding="utf-8")
        self.path = target
        return target


def load_fixture(path: Union[str, Path]) -> PipelineFixture:
    """Read a fixture file written by ``--save-fixture``."""
    source = Path(path)
    try:
        raw: Any = json.loads(source.read_text(encoding="utf-8"))
    except OSError as exc:
        raise FixtureError(f"cannot read fixture {source}: {exc}") from exc
    except ValueError as exc:
        raise FixtureError(f"fixture {source} is not valid JSON: {exc}") from exc
    if not isinstance(raw, dict) or "reflowfy_fixture" not in raw or "pipeline" not in raw:
        raise FixtureError(f"{source} is not a reflowfy fixture (no 'reflowfy_fixture' key)")
    data: Dict[str, Any] = raw  # pyright: ignore[reportUnknownVariableType]
    version = data["reflowfy_fixture"]
    if not isinstance(version, int) or version > FIXTURE_VERSION:
        raise FixtureError(
            f"{source} is fixture format {version!r}; this reflowfy reads up to "
            f"{FIXTURE_VERSION}. Upgrade reflowfy, or record the fixture again."
        )
    jobs: List[List[Any]] = list(data.get("jobs") or [])
    job_params: List[Dict[str, Any]] = list(data.get("job_params") or [])
    return PipelineFixture(
        pipeline=str(data["pipeline"]),
        params=dict(data.get("params") or {}),
        context=dict(data.get("context") or {}),
        jobs=jobs,
        job_params=job_params + [{} for _ in range(len(jobs) - len(job_params))],
        http=list(data.get("http") or []),
        source_calls=list(data.get("source_calls") or []),
        step_outputs=dict(data.get("step_outputs") or {}),
        step_params=dict(data.get("step_params") or {}),
        step_origins=dict(data.get("step_origins") or {}),
        frozen_steps=list(data.get("frozen_steps") or []),
        expected=dict(data.get("expected") or {}),
        ignore=list(data.get("ignore") or []),
        redacted=list(data.get("redacted") or []),
        recorded_at=str(data.get("recorded_at") or ""),
        reflowfy_version=str(data.get("reflowfy_version") or ""),
        path=source,
    )


def _destination_shown(destination: Any) -> Dict[str, Any]:
    """Where the records went, without the credential's hash: a fixture is committed, and
    replays the same after a credential changed."""
    identity = destination_identity(destination)
    identity.pop("credential", None)
    return cast(Dict[str, Any], redact_config(identity))


def expected_from(result: PipelineResult) -> Dict[str, Any]:
    """The part of a run a fixture pins down, in JSON form."""
    failed = [
        {"position": kept.position, "error_type": failure_type(kept.error)}
        for kept in result.failed_records
    ]
    return {
        **({"failed_records": failed} if failed else {}),
        "sent": to_json_safe([job.records if job.sent else [] for job in result.jobs]),
        "records_skipped": result.records_skipped,
        "skip_reasons": dict(result.skip_reasons),
        "jobs_dropped": list(result.jobs_dropped),
        # Class and config without credentials: what the dedup hash already uses, then
        # masked as the CLI prints it. The dedup rule keeps a Cookie header and a URL's
        # ?apikey= value (it drops by key name only), and a fixture is committed.
        "destinations": to_json_safe(
            [
                (_destination_shown(job.destination) if job.destination is not None else None)
                for job in result.jobs
            ]
        ),
        # The runs each job would start (start_pipeline, pipeline_destination), records
        # included: what is handed to another pipeline is output too.
        "started_pipelines": to_json_safe(
            [
                [
                    {
                        "pipeline": request.pipeline,
                        "params": redact_config(request.params),
                        "rate_limit": request.rate_limit,
                        "records": request.records,
                    }
                    for request in job.started_pipelines
                ]
                for job in result.jobs
            ]
        ),
    }


def _prepare(pipeline: PipelineRef, params: Dict[str, Any]) -> Tuple[Any, Dict[str, Any]]:
    """A private copy of the pipeline and the flat params a run of it starts from."""
    fork = private_copy(resolve_pipeline(pipeline))
    return fork, starting_params(fork, params)


def replay(
    fixture: PipelineFixture, *, freeze_steps: Optional[Sequence[str]] = None
) -> PipelineResult:
    """Run the fixture's input through the pipeline with its recorded answers.

    Offline: the pipeline's source is never built, a request the fixture does not
    hold raises :class:`UnmockedCallError`, and nothing is sent.
    """
    fork, flat = _prepare(fixture.pipeline, fixture.params)
    flat.update({key: fixture.context[key] for key in _CONTEXT_KEYS if key in fixture.context})
    frozen: List[str] = []
    for name in [*fixture.frozen_steps, *(freeze_steps or [])]:
        if name not in frozen:
            frozen.append(name)
    missing = [name for name in frozen if name not in fixture.step_outputs]
    if missing:
        raise FixtureError(
            f"the fixture holds no output for step(s) {', '.join(missing)}. A step can only "
            "be frozen on replay if it was frozen when the fixture was recorded: record it "
            f"again with --freeze-step {missing[0]}."
        )
    plan = [
        job(copy.deepcopy(records), **params)
        for records, params in zip(fixture.jobs, fixture.job_params)
    ]
    session = Session(
        "replay",
        http=copy.deepcopy(fixture.http),
        source_calls=copy.deepcopy(fixture.source_calls),
        strict_sources=True,
        redact_query=fixture.redacted,
    )
    hooks = StepHooks(
        frozen=set(frozen),
        outputs=fixture.step_outputs,
        written=fixture.step_params,
        origins=fixture.step_origins,
    )
    with activate(session):
        return execute(fork, flat, lambda: plan, session, hooks=hooks)


def _masked(key: str, pinned: Any) -> Any:
    """What a fixture pins down under ``key``, as JSON and without secrets."""
    pinned = json.loads(json.dumps(pinned, default=str))
    if key == "destinations":
        configs: List[Any] = pinned or []
        return [config and redact_config(config) for config in configs]
    if key == "started_pipelines":
        return [
            [{**start, "params": redact_config(start.get("params") or {})} for start in job]
            for job in pinned
        ]
    return mask_url_passwords_in(pinned)


def _diff_pinned(key: str, expected: Any, actual: Any) -> List[str]:
    """The differences under ``key``, which quote no secret. A fixture of an earlier release
    can hold one that a run now hides: only that is no difference."""
    if not diff_values(expected, actual, key):
        return []
    before, after = _masked(key, expected), _masked(key, actual)
    lines = diff_values(before, after, key)
    if lines and key == "skip_reasons" and expected:
        # Only what is shown leaves half a URL out: compared so, two URLs would be one.
        lines = diff_values(_without_half_urls(expected, after), after, key)
    return lines


def _without_half_urls(reasons: Dict[str, int], known: Dict[str, int]) -> Dict[str, int]:
    """``reasons`` masked, those not in ``known`` without a URL at the end of a full length:
    1.3.0 cut a reason before it masked it, and half a URL has no ``@`` to tell its password by."""
    shown: Dict[str, int] = {}
    for reason, times in reasons.items():
        masked = mask_url_passwords_in_text(reason) or ""
        if masked not in known and len(reason) >= MAX_SKIP_REASON_LENGTH:
            masked = _HALF_URL.sub("://…", masked)
        shown[masked] = shown.get(masked, 0) + times
    return shown


def diff_fixture(result: PipelineResult, fixture: PipelineFixture) -> List[str]:
    """What a run did differently from what the fixture expects; empty when it matches."""
    if result.error is not None:
        failed = f"the pipeline failed: {type(result.error).__name__}: {result.error}"
        return [mask_url_passwords_in_text(failed) or ""]
    expected: Dict[str, Any] = without_fields(fixture.expected, fixture.ignore)
    actual: Dict[str, Any] = without_fields(expected_from(result), fixture.ignore)
    lines: List[str] = []
    sent_before: List[Any] = list(expected.get("sent") or [])
    sent_after: List[Any] = list(actual["sent"])
    if len(sent_before) != len(sent_after):
        lines.append(f"jobs: {len(sent_before)} → {len(sent_after)}")
    for index, (before, after) in enumerate(zip(sent_before, sent_after)):
        if len(before) != len(after):
            lines.append(f"job {index}: {len(before)} record(s) sent → {len(after)}")
        for position, (old, new) in enumerate(zip(before, after)):
            lines.extend(
                f"job {index}, record {position}: {line}" for line in diff_values(old, new)
            )
    for key in ("records_skipped", "skip_reasons", "jobs_dropped", "destinations"):
        lines.extend(_diff_pinned(key, expected.get(key), actual[key]))
    # Fixtures saved before started_pipelines existed do not hold it: not compared.
    if "started_pipelines" in expected:
        lines.extend(
            _diff_pinned(
                "started_pipelines", expected["started_pipelines"], actual["started_pipelines"]
            )
        )
    # Only in the fixtures of runs that set records aside (on_error="keep").
    lines.extend(
        diff_values(
            expected.get("failed_records", []), actual.get("failed_records", []), "failed_records"
        )
    )
    return lines


def assert_matches_fixture(result: PipelineResult, fixture: PipelineFixture) -> None:
    """Fail, listing every difference, unless ``result`` is what the fixture expects."""
    lines = diff_fixture(result, fixture)
    if lines:
        where = f" ({fixture.path})" if fixture.path else ""
        raise AssertionError(
            f"pipeline '{fixture.pipeline}' no longer matches its fixture{where}:\n"
            f"{summarize(lines)}\n"
            "If the change is intended, update the expected output:\n"
            f"  reflowfy test {fixture.pipeline} --fixture "
            f"{fixture.path or '<file>'} --update-fixture"
        )


def run_fixture(
    fixture: Union[str, Path, PipelineFixture],
    *,
    freeze_steps: Optional[Sequence[str]] = None,
    check: bool = True,
) -> PipelineResult:
    """Replay a fixture and assert the pipeline still does what it recorded.

    Example:
        >>> def test_orders_eu():
        ...     run_fixture("tests/fixtures/orders_eu.json")

    ``check=False`` only replays, for a test that asserts something of its own on
    the returned result.
    """
    loaded = fixture if isinstance(fixture, PipelineFixture) else load_fixture(fixture)
    result = replay(loaded, freeze_steps=freeze_steps)
    if check:
        assert_matches_fixture(result, loaded)
    return result


def update_fixture(fixture: Union[str, Path, PipelineFixture]) -> Tuple[PipelineFixture, List[str]]:
    """Recompute a fixture's expected output from its saved input, and save it.

    No real system is involved. Returns the fixture and what changed, so the
    caller can show it; review the file's diff before committing.
    """
    loaded = fixture if isinstance(fixture, PipelineFixture) else load_fixture(fixture)
    result = replay(loaded)
    if result.error is not None:
        raise FixtureError(
            f"the pipeline fails on this fixture, so there is no output to save: "
            f"{type(result.error).__name__}: {result.error}"
        ) from result.error
    changes = diff_fixture(result, loaded)
    loaded.expected = expected_from(result)
    loaded.reflowfy_version = reflowfy.__version__
    if loaded.path is not None:
        loaded.save()
    return loaded, changes


def _json_in(text: str) -> Optional[List[Any]]:
    """The JSON values ``text`` is: one, or one a line (NDJSON); None when it is neither."""
    for parts in ([text], [line for line in text.splitlines() if line.strip()]):
        try:
            return [json.loads(part) for part in parts]
        except ValueError:
            continue
    return None


def _redact_text(text: str, fields: Sequence[str]) -> str:
    """``text`` with the fields masked, if it is JSON sent under another content type. As
    it was sent when there is nothing to mask."""
    values = _json_in(text)
    clean = redact(values, fields)
    if values is None or clean == values:
        return text
    end = "\n" if text.endswith("\n") else ""
    return "\n".join(json.dumps(value, ensure_ascii=False) for value in clean) + end


def _redact_exchange(exchange: Dict[str, Any], fields: Sequence[str]) -> Dict[str, Any]:
    response = dict(exchange["response"])
    encoding = response.get("body_encoding")
    if encoding is None:
        response["body"] = redact(response.get("body"), fields)
    elif encoding == "text":
        response["body"] = _redact_text(str(response["body"]), fields)
    names = {name.lower() for name in fields}
    headers = cast(Dict[str, str], response.get("headers") or {})
    response["headers"] = {
        name: REDACTED if name.lower() in names else value for name, value in headers.items()
    }
    return {**exchange, "response": response}


def _not_masked(http: Sequence[Dict[str, Any]], fields: Sequence[str]) -> List[str]:
    """One line per stored answer that is not JSON and still names a field to mask."""
    names = sorted({name.rsplit(".", 1)[-1] for name in fields})
    notes: List[str] = []
    for exchange in http:
        request, response = exchange["request"], exchange["response"]
        text = str(response["body"]) if response.get("body_encoding") == "text" else ""
        named = [name for name in names if name.lower() in text.lower()]
        if named and _json_in(text) is None:
            notes.append(
                f"the answer to {request['method']} {request['url']} is not JSON, so "
                f"{', '.join(named)} could not be masked in it"
            )
    return notes


def record_fixture(
    pipeline: PipelineRef,
    params: Optional[Dict[str, Any]] = None,
    *,
    limit: Optional[int] = None,
    redact_fields: Sequence[str] = (),
    ignore: Sequence[str] = (),
    freeze_steps: Sequence[str] = (),
    max_body_kb: int = 256,
) -> PipelineFixture:
    """Run the pipeline against its real source and return the run as a fixture.

    The only function here that touches real systems: it fetches from the source
    and lets the steps make their calls. It never sends to the destination.

    Args:
        pipeline: Name, class or instance.
        params: The user's parameters (validated as for any run).
        limit: Stop after this many fetched records.
        redact_fields: Fields to mask (see :func:`reflowfy.testing.diff.redact`), in
            the input, in recorded JSON responses and source records, and so in
            the expected output.
        ignore: Fields left out when a replay is compared, e.g. a timestamp.
        freeze_steps: Steps whose output is saved and replayed instead of run, for
            a step whose calls cannot be recorded (a raw socket, a database driver).
        max_body_kb: Largest HTTP response body stored.

    Raises:
        ValueError: Invalid parameters, or one the pipeline does not declare.
        FixtureError: The pipeline failed, fetched nothing, or the fixture does not
            replay (a step's request depends on a redacted field).
    """
    fork, flat = _prepare(pipeline, params or {})
    refuse_undeclared(fork, params or {})
    user_params = {k: v for k, v in flat.items() if k not in FRAMEWORK_KEYS}
    errors = fork.validate_parameters(user_params)
    if errors:
        raise ValueError(f"Invalid parameters: {'; '.join(errors)}")
    # A credential-named parameter (api_token, password…) is masked in the file as
    # --redact masks a field: reflowfy test printed it as *** and then saved it in clear.
    # A number is none: max_tokens=512 was masked, and the replay ran on "<redacted>".
    masked_params = [
        name
        for name, value in user_params.items()
        if is_sensitive_key(name)
        and name not in redact_fields
        and value is not None
        and not isinstance(value, (bool, int, float))
    ]
    redact_fields = [*redact_fields, *masked_params]
    masked_note = (
        f"parameter(s) {', '.join(masked_params)} are named like a credential, so the "
        "fixture holds and replays them as <redacted>"
    )

    hooks = StepHooks(capture=set(freeze_steps))
    session = Session("record", max_body_bytes=max_body_kb * 1024, redact_query=list(redact_fields))
    with activate(session):
        result = execute(
            fork,
            flat,
            lambda: refuse_unplannable(fork.define_jobs, fork.define_jobs(flat)),
            session,
            send=False,
            limit=limit,
            hooks=hooks,
        )
    if result.error is not None:
        raise FixtureError(
            "the pipeline failed while recording, so there is nothing to save: "
            f"{type(result.error).__name__}: {result.error}"
        ) from result.error
    kept = [recorded for recorded in result.jobs if recorded.fetched]
    if not kept:
        raise FixtureError(
            "the pipeline fetched no records, so there is nothing to save. Check the "
            "parameters, or the source."
        )
    never_ran = [name for name in freeze_steps if name not in hooks.captured]
    if never_ran:
        ran = sorted({step.name for step in result.steps}) or ["none"]
        raise FixtureError(
            f"--freeze-step {never_ran[0]}: no step of that name ran. Steps that ran: "
            f"{', '.join(ran)}"
        )

    fixture = PipelineFixture(
        pipeline=fork.name,
        # A PushPipeline's input is params["records"]: it was saved unmasked.
        params=redact(to_json_safe(dict(fork.apply_defaults(dict(params or {})))), redact_fields),
        context={key: flat[key] for key in _CONTEXT_KEYS},
        jobs=[redact(recorded.fetched, redact_fields) for recorded in kept],
        job_params=[
            redact(
                to_json_safe(
                    {
                        key: value
                        for key, value in recorded.job_params.items()
                        if key not in FRAMEWORK_KEYS and flat.get(key, FRAMEWORK_KEYS) != value
                    }
                ),
                redact_fields,
            )
            for recorded in kept
        ],
        http=[_redact_exchange(exchange, redact_fields) for exchange in session.recorded_http],
        source_calls=[
            {**call, "records": redact(call["records"], redact_fields)}
            for call in session.recorded_source_calls
        ],
        step_outputs=_per_job(hooks, kept, 0, redact_fields),
        step_params=_per_job(hooks, kept, 1, redact_fields),
        step_origins={
            use: per_job
            for use, per_job in _per_job(hooks, kept, 2, redact_fields).items()
            if any(origins is not None for origins in per_job)
        },
        frozen_steps=list(freeze_steps),
        ignore=list(ignore),
        redacted=list(redact_fields),
        recorded_at=datetime.now(timezone.utc).isoformat(timespec="seconds"),
        reflowfy_version=reflowfy.__version__,
    )
    fixture.notes = _not_masked(fixture.http, redact_fields)
    if masked_params:
        fixture.notes.append(masked_note)

    try:
        replayed = replay(fixture)
    except UnmockedCallError as exc:
        raise FixtureError(
            f"recorded, but the fixture does not replay: {exc} A step that builds a "
            "request from a redacted field, or from something that changes on every run "
            "(a timestamp, a random id), cannot be replayed: freeze it with --freeze-step."
        ) from exc
    if replayed.error is not None:
        raise FixtureError(
            "recorded, but the pipeline fails when the fixture is replayed: "
            f"{type(replayed.error).__name__}: {replayed.error}"
            + (f" ({masked_note})" if masked_params else "")
        ) from replayed.error
    fixture.expected = expected_from(replayed)

    # A second replay must give the same output, or the fixture can never pass.
    again = replay(fixture)
    unstable = diff_fixture(again, fixture)
    if unstable:
        outputs = [fixture.expected, expected_from(again)]
        # A count of records or jobs that changes has no field to ignore.
        fields = [
            name
            for name in sorted({_field_of(line) for line in unstable})
            if without_fields(outputs, [name]) != outputs
        ]
        ignoring = (
            f"Leave what changes out of the comparison (--ignore {','.join(fields)}), or freeze"
            if fields
            else "Freeze"
        )
        raise FixtureError(
            "the pipeline's output changes from one run to the next, so this fixture "
            f"would fail every time:\n{summarize(unstable, limit=5)}\n"
            f"{ignoring} the step that produces it (--freeze-step)."
        )
    other = _unlike_the_recording(kept, replayed, fixture)
    if other:
        fixture.notes.append(
            "replayed, the pipeline gives other records than the run just recorded, and the "
            f"fixture expects the replay's:\n{summarize(other, limit=5)}\n"
            "Expected when a step computes from a masked field; otherwise a step depends on "
            "something the fixture does not hold"
        )
    return fixture


def _per_job(
    hooks: StepHooks, kept: List[JobResult], part: int, redact_fields: Sequence[str]
) -> Dict[str, List[Any]]:
    """The captured outputs (``part`` 0), written params (1) or origins (2) of each frozen
    step, per job."""
    return {
        use: [
            redact(by_job[job.index][part], redact_fields) if job.index in by_job else None
            for job in kept
        ]
        for use, by_job in hooks.captured.items()
    }


def _unlike_the_recording(
    recorded: List[JobResult], replayed: PipelineResult, fixture: PipelineFixture
) -> List[str]:
    """How the replay's records differ from the recorded run's, masked as the fixture is."""
    lines: List[str] = []
    for index, (real, again) in enumerate(zip(recorded, replayed.jobs)):
        before = without_fields(
            redact(to_json_safe(real.records), fixture.redacted), fixture.ignore
        )
        after = without_fields(
            redact(to_json_safe(again.records), fixture.redacted), fixture.ignore
        )
        lines.extend(diff_values(before, after, f"job {index}"))
    return lines


def _field_of(line: str) -> str:
    """The field a difference line is about: ``job 0, record 1: a.b[2].c: 1 → 2`` -> ``c``."""
    path = line.split(": ")[1] if line.startswith("job ") else line.split(":")[0]
    return path.split(".")[-1].split("[")[0]
