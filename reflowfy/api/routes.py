"""Dynamic route generation for pipelines."""

import logging
import os
from typing import AbstractSet, Annotated, Any, Callable, Dict, List, Literal, Optional, cast
from inspect import Parameter, Signature

import pydantic
import json

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.concurrency import run_in_threadpool

from reflowfy.contracts import PipelineRunResponse
from reflowfy.core.abstract_pipeline import RESERVED_ROUTE_PARAMS, names_choice
from reflowfy.core.run_reason import RUN_REASON_PARAM, RunReason
from reflowfy.core.secrets import mask_error_text
from reflowfy.store.states import ExecutionState

logger = logging.getLogger(__name__)


def _check_status(status: Any) -> None:
    """Raise HTTP 422 if the execution failed, 502 if the ReflowManager did."""
    if status.state == ExecutionState.FAILED:
        raise HTTPException(
            status_code=502 if status.metadata.get("upstream_error") else 422,
            detail=(
                # The manager refused it, or never got it: no execution exists under the
                # id we picked (a 502 used to name it, and its /status answered 404).
                {"error": status.error_message}
                if status.metadata.get("rejected") or status.metadata.get("not_created")
                else {"error": status.error_message, "execution_id": status.execution_id}
            ),
        )


def _run_body(
    pipeline: Any,
    client: Any,
    runtime_params_dict: Dict[str, Any],
    mode: Optional[str],
    rate_limit: float | None,
    record_rate_limit: float | None = None,
    reason: Optional[str] = None,
) -> PipelineRunResponse:
    """Forward one run to the manager and answer with what it said.

    ``mode`` None leaves it to the manager's ``EXECUTION_MODE``: a run on the local
    stack (no workers) used to default to `distributed` and fail on Kafka.
    """
    pipeline_name = pipeline.name
    mode_label = mode if mode in ("local", "distributed") else None

    logger.info(
        "Running pipeline %s (mode=%s, rate_limit=%s, %d params)",
        pipeline_name,
        mode_label,
        rate_limit if rate_limit else "default",
        len(runtime_params_dict),
        extra={
            "event": "run_requested",
            "pipeline_name": pipeline_name,
            "mode": mode_label,
            "rate_limit": rate_limit,
            "record_rate_limit": record_rate_limit,
            "has_reason": reason is not None,
            "param_count": len(runtime_params_dict),
        },
    )

    try:
        status = client.execute(
            pipeline=pipeline,
            runtime_params=runtime_params_dict,
            rate_limit_override=rate_limit,
            record_rate_limit_override=record_rate_limit,
            reason=reason,
            mode=mode_label,
        )
    except Exception as e:
        logger.exception(
            "Execution raised for pipeline %s",
            pipeline_name,
            extra={"event": "run_failed", "pipeline_name": pipeline_name},
        )
        raise HTTPException(status_code=500, detail=mask_error_text(str(e)))

    _check_status(status)

    logger.info(
        "Execution %s accepted (state=%s)",  # the run goes on: "completed" misled
        status.execution_id,
        status.state,
        extra={
            "event": "run_finished",
            "execution_id": status.execution_id,
            "pipeline_name": pipeline_name,
            "state": status.state,
        },
    )

    return PipelineRunResponse(
        execution_id=status.execution_id,
        pipeline_name=pipeline_name,
        mode=status.metadata.get("mode") or mode_label or "distributed",
        rate_limit=rate_limit,
        record_rate_limit=record_rate_limit,
        status=status.to_dict(),
    )


def pipeline_folder(pipeline: Any, module_name: Optional[str] = None) -> str:
    """Folder of the pipeline's file relative to the pipeline module, '' at the top level.

    ``pipelines/bob1_pipeline/pipeline1.py`` (module ``pipelines.bob1_pipeline.pipeline1``)
    gives ``"bob1_pipeline"``; ``pipelines/a/b/x.py`` gives ``"a/b"``. A pipeline defined
    outside the pipeline module (a test, an installed package) counts as top level.
    """
    if module_name is None:
        module_name = os.getenv("PIPELINE_MODULE", "pipelines")
    defined_in = type(pipeline).__module__
    prefix = module_name + "."
    if not defined_in.startswith(prefix):
        return ""
    parts = defined_in[len(prefix) :].split(".")
    return "/".join(parts[:-1])  # drop the file name itself


def pipeline_route_base(pipeline: Any) -> str:
    """URL prefix of a pipeline's routes: ``/pipelines[/<folder>]/<name>``."""
    folder = pipeline_folder(pipeline)
    return f"/pipelines/{folder}/{pipeline.name}" if folder else f"/pipelines/{pipeline.name}"


def _pipeline_tags(pipeline: Any) -> List[str]:
    """Swagger section: ``pipelines`` at the top level, the folder (``bob1_pipeline``) in one."""
    folder = pipeline_folder(pipeline)
    return [folder or "pipelines"]


def _register(
    app: FastAPI, method: str, pipeline: Any, suffix: str, endpoint: Any, **kwargs: Any
) -> None:
    """Register ``endpoint`` under the pipeline's folder-aware path."""
    route = getattr(app, method)
    route(f"{pipeline_route_base(pipeline)}/{suffix}", tags=_pipeline_tags(pipeline), **kwargs)(
        endpoint
    )


def _param_annotation(p: Any) -> Any:
    """Return the type annotation for a PipelineParameter.

    Parameters with `choices` become a Literal type so that
    Swagger UI renders them as a dropdown.
    """
    if p.choices:
        literal_form: Any = Literal  # built from the choices at run time, not a type to mypy
        return literal_form[tuple(p.choices)]
    return p.param_type


def _shown_default(p: Any) -> Any:
    """The default the OpenAPI document may show: one that is or holds a credential is left
    out. The manager applies the real one; only what the caller sent is passed on."""
    return p.default if p.shown_default() == p.default else None


def _query_parameter(p: Any) -> Parameter:
    """The run route's query parameter for a scalar (or choices) PipelineParameter."""
    description = p.description or f"Runtime parameter: {p.name}"
    shown = None if p.required else _shown_default(p)
    default = Parameter.empty if p.required else shown
    annotation = _param_annotation(p)
    if p.choices and not all(isinstance(c, str) for c in p.choices):
        # A query string is text, and pydantic matches a Literal by value: "1" is not 1,
        # so every int or bool choice the Swagger dropdown offered was refused. FastAPI
        # applies a validator only with the Query inside the Annotated.
        annotated: Any = Annotated
        validator = pydantic.BeforeValidator(_choice_from_text(p.choices))
        return Parameter(
            p.name,
            Parameter.KEYWORD_ONLY,
            default=default,
            annotation=annotated[annotation, validator, Query(description=description)],
        )
    query = Query(... if p.required else shown, description=description)
    return Parameter(p.name, Parameter.KEYWORD_ONLY, default=query, annotation=annotation)


_TRUE_TEXT = ("true", "1", "yes", "on")
_FALSE_TEXT = ("false", "0", "no", "off")


def _choice_from_text(choices: List[Any]) -> Callable[[Any], Any]:
    """The choice a query-string value names (``"1"`` → ``1``, ``"true"`` → ``True``)."""

    def pick(value: Any) -> Any:
        if not isinstance(value, str):
            return value
        for choice in choices:
            if isinstance(choice, bool):
                if value.lower() in (_TRUE_TEXT if choice else _FALSE_TEXT):
                    return choice
            elif names_choice(value, choice):
                return choice
        return value  # pydantic refuses it, listing the choices

    return pick


# list/dict parameters are accepted in the JSON request body; scalar parameters
# (str/int/float/bool, or anything with `choices`) are exposed as query params.
_BODY_PARAM_TYPES = (list, dict)


def _is_body_param(p: Any) -> bool:
    """Whether a PipelineParameter is carried in the request body vs the query string.

    List/dict values (e.g. a PushPipeline's `records` list) don't round-trip well as query params —
    they get clunky Swagger rendering and string-coerced items — so they go in the
    body. Anything with `choices` stays a query-string dropdown.
    """
    return p.choices is None and p.param_type in _BODY_PARAM_TYPES


def _create_run_route(app: FastAPI, pipeline: Any, client: Any, params: Any) -> None:
    """
    Register the POST /pipelines/{name}/run route for a pipeline.

    Parameters are split by type: list/dict params go in the JSON request body,
    scalar params are exposed as typed query parameters. `mode`, `rate_limit`,
    `record_rate_limit` and `run_reason` are always query parameters.
    """
    pipeline_name = pipeline.name
    body_params = [p for p in params if _is_body_param(p)]
    query_params = [p for p in params if not _is_body_param(p)]

    reserved = RESERVED_ROUTE_PARAMS & {p.name for p in params}
    if reserved:
        raise ValueError(
            f"Pipeline '{pipeline_name}' declares parameter(s) {sorted(reserved)} that collide "
            f"with the run route's reserved names ({', '.join(sorted(RESERVED_ROUTE_PARAMS))}); "
            "rename them."
        )

    mode_param = Parameter(
        "mode",
        Parameter.KEYWORD_ONLY,
        default=Query(
            None,
            description=(
                "Execution mode: 'local' or 'distributed'. Unset: the manager's "
                "EXECUTION_MODE (the local Docker stack runs `local`, with no workers)."
            ),
        ),
        annotation=Optional[Literal["local", "distributed"]],
    )
    rate_limit_param = Parameter(
        "rate_limit",
        Parameter.KEYWORD_ONLY,
        default=Query(None, description=_rate_limit_description(pipeline)),
        annotation=float,
    )
    record_rate_limit_param = Parameter(
        "record_rate_limit",
        Parameter.KEYWORD_ONLY,
        default=Query(None, ge=0, description=_record_rate_limit_description(pipeline)),
        annotation=float,
    )
    reason_param = Parameter(
        RUN_REASON_PARAM,
        Parameter.KEYWORD_ONLY,
        default=None,
        annotation=Annotated[
            RunReason, Query(description="Why you run it (optional); shown on the execution.")
        ],
    )
    sig_params = [mode_param, rate_limit_param, record_rate_limit_param, reason_param]

    if body_params:
        fields: Dict[str, Any] = {}
        for p in body_params:
            default = ... if p.required else _shown_default(p)
            fields[p.name] = (
                _param_annotation(p),
                pydantic.Field(
                    default, description=p.description or f"Runtime parameter: {p.name}"
                ),
            )
        # A misspelt body field is a 422, not a run on the defaults.
        BodyModel = pydantic.create_model(
            f"{pipeline_name}_Body",
            __config__=pydantic.ConfigDict(extra="forbid"),
            **fields,
        )
        sig_params.insert(
            0,
            Parameter(
                "body",
                Parameter.KEYWORD_ONLY,
                # Required only if a body parameter is: otherwise omitting it is valid.
                default=... if any(p.required for p in body_params) else None,
                annotation=BodyModel,
            ),
        )

    sig_params += [_query_parameter(p) for p in query_params]

    sig_params.insert(0, Parameter("request", Parameter.KEYWORD_ONLY, annotation=Request))
    known_query = (RESERVED_ROUTE_PARAMS - {"body"}) | {p.name for p in query_params}
    declared = sorted(p.name for p in params)

    async def run_pipeline(
        request: Request,
        mode: Optional[str] = None,
        rate_limit: Optional[float] = None,
        record_rate_limit: Optional[float] = None,
        run_reason: Optional[str] = None,
        body: Any = None,
        **kwargs: Any,
    ) -> PipelineRunResponse:
        """Execute pipeline. List/dict params come from the JSON body; scalars from the query string."""
        await _refuse_undeclared(request, known_query, declared, has_body=bool(body_params))
        # Only what the caller sent: the manager applies the defaults. A parameter left out
        # went on as None, which `params.get("top", 5)` and a SQL `{{ kind }}` take as given.
        runtime_params = {k: v for k, v in kwargs.items() if k in request.query_params}
        if body is not None:
            runtime_params.update(body.model_dump(exclude_unset=True))
        # A thread: the client waits for the manager (up to its timeout), and on the event
        # loop one slow answer stopped every other request, /health included.
        return await run_in_threadpool(
            _run_body,
            pipeline=pipeline,
            client=client,
            runtime_params_dict=runtime_params,
            mode=mode,
            rate_limit=rate_limit,
            record_rate_limit=record_rate_limit,
            reason=run_reason,
        )

    setattr(run_pipeline, "__signature__", Signature(parameters=sig_params))

    _register(
        app,
        "post",
        pipeline,
        "run",
        run_pipeline,
        response_model=PipelineRunResponse,
        summary=f"Run {pipeline_name}",
        description=(
            (f"{pipeline.description}\n\n" if pipeline.description else "")
            + f"Execute {pipeline_name}. Use mode='local' for testing, 'distributed' for production."
        ),
    )

    body_str = ("body: " + ", ".join(p.name for p in body_params)) if body_params else "no body"
    query_str = "&".join(p.name + "=..." for p in query_params)
    full_query = "?mode=distributed&rate_limit=..." + (f"&{query_str}" if query_str else "")
    logger.debug(
        "Registered POST %s/run%s [%s]",
        pipeline_route_base(pipeline),
        full_query,
        body_str,
        extra={"event": "route_registered"},
    )


async def _refuse_undeclared(
    request: Request, known_query: AbstractSet[str], declared: List[str], has_body: bool
) -> None:
    """422 for a query parameter the pipeline does not declare, or a body it does not take.

    A misspelt ``?regoin=us`` used to be dropped and the run went ahead on the default
    region; so did ``{"region": "us"}`` sent as JSON to a pipeline whose parameters are
    all query parameters.
    """
    unknown = sorted(set(request.query_params) - known_query)
    in_body = [name for name in unknown if name in declared]
    if in_body:
        # A declared list/dict parameter: it was called "unknown" while the answer
        # listed it among the declared ones.
        raise HTTPException(
            status_code=422,
            detail={
                "error": (
                    f"parameter(s) {in_body} go in the JSON request body, not the query "
                    'string (lists and objects): {"' + in_body[0] + '": [...]}'
                ),
                "declared_parameters": declared,
            },
        )
    if unknown:
        raise HTTPException(
            status_code=422,
            detail={
                "error": f"unknown query parameter(s) {unknown}",
                "declared_parameters": declared,
            },
        )
    if has_body:
        return  # the body model forbids extra fields itself
    raw = (await request.body()).strip()
    if not raw:
        return
    try:
        sent: object = json.loads(raw)
    except ValueError:
        sent = raw
    if sent is None or sent == {}:
        return
    fields = [str(k) for k in cast(Dict[object, object], sent)] if isinstance(sent, dict) else []
    raise HTTPException(
        status_code=422,
        detail={
            "error": (
                "this pipeline takes no request body; pass its parameters in the query "
                "string" + (f" (?{fields[0]}=...)" if fields else "")
            ),
            "declared_parameters": declared,
        },
    )


def _rate_limit_description(pipeline: Any) -> str:
    text = "Override rate limit (jobs per minute)."
    if pipeline.rate_limit:
        text += f" Pipeline default: {pipeline.rate_limit:g}; leave empty to use it."
    return text


def _record_rate_limit_description(pipeline: Any) -> str:
    text = "Override the record rate limit (records sent per minute, all workers together)."
    if pipeline.record_rate_limit:
        text += f" Pipeline default: {pipeline.record_rate_limit:g}; leave empty to use it."
    return text


def create_pipeline_routes(app: FastAPI, pipeline: Any, client: Any) -> None:
    """
    Create the dynamic POST /pipelines[/{folder}]/{name}/run route for a pipeline.

    ``folder`` is the pipeline file's directory relative to the pipeline module
    (``pipelines/bob1_pipeline/p1.py`` → ``bob1_pipeline``), and Swagger groups the
    route under a ``{folder}`` tag (e.g. ``bob1_pipeline``). Top-level pipelines are unchanged.
    """
    # get_all_parameters() is the declared params plus any the pipeline injects
    # (PushPipeline adds the built-in 'records').
    _create_run_route(app, pipeline, client, pipeline.get_all_parameters())
