"""The deploy files carry the tracing settings: which jobs' traces are kept is decided where
jobs run (the workers; the manager in local mode)."""

from pathlib import Path

import yaml

ROOT = Path(__file__).parents[2] / "reflowfy"
CHART = ROOT / "helm/reflowfy"
SETTINGS = (
    "REFLOWFY_TRACE_SAMPLE_RATIO",
    "REFLOWFY_TRACE_KEEP_ERRORS",
    "REFLOWFY_TRACE_SLOW_JOB_SECONDS",
    "REFLOWFY_TRACE_STEPS",
    "REFLOWFY_TRACE_MAX_BUFFERED_SPANS",
)


def test_the_chart_passes_them_on() -> None:
    helpers = (CHART / "templates/_helpers.tpl").read_text()
    for name in ("OTEL_TRACES_SAMPLER", *SETTINGS):
        assert f"- name: {name}\n" in helpers, name
    otel = yaml.safe_load((CHART / "values.yaml").read_text())["observability"]["otel"]
    assert otel["jobs"] == {
        "sampleRatio": "",
        "keepErrors": True,
        "slowJobSeconds": "",
        "steps": True,
        "maxBufferedSpans": 500,
    }


def test_the_scaffolded_compose_forwards_them_from_env() -> None:
    compose = yaml.safe_load((ROOT / "templates/docker-compose.yml").read_text())
    manager = compose["services"]["reflow-manager"]["environment"]
    for name in SETTINGS:
        assert manager[name].startswith("${" + name + ":-"), name
    # An _ARG alone is ignored by OpenTelemetry: the sampler has to be named too.
    for service in ("api", "reflow-manager"):
        env = compose["services"][service]["environment"]
        assert env["OTEL_TRACES_SAMPLER"] == "${OTEL_TRACES_SAMPLER:-traceidratio}", service
    env_file = (ROOT / "templates/.env.template").read_text()
    assert all(f"\n{name}=" in env_file for name in SETTINGS)
