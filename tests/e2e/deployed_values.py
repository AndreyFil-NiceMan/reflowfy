"""What `reflowfy deploy` hands helm, read back (a helm stand-in on PATH: there is no
cluster here), and ClickHouse read as the services deployed with it would."""

import json
import stat
from pathlib import Path
from typing import Any, Dict

import httpx

from tests.cli.conftest import Project

HELM = """#!/bin/sh
printf '%s\\n' "$@" > "{seen}/argv"
while [ $# -gt 0 ]; do
  if [ "$1" = "-f" ]; then cat "$2" > "{seen}/secrets"; fi
  shift
done
"""


def deployed_values(project: Project, seen: Path, env: Dict[str, str]) -> Dict[str, str]:
    """Every chart value a deploy with ``env`` sets, those of its secret file included."""
    bin_dir = seen / "bin"
    bin_dir.mkdir(parents=True)
    helm = bin_dir / "helm"
    helm.write_text(HELM.format(seen=seen))
    helm.chmod(helm.stat().st_mode | stat.S_IXUSR)
    result = project.cli(
        "deploy",
        "--registry",
        "reg.local",
        "--kafka",
        "k:9092",
        "--no-kafka-sasl",
        env={"PATH": f"{bin_dir}:/usr/bin:/bin", **env},
    )
    assert result.code == 0, str(result)
    argv = (seen / "argv").read_text().splitlines()
    values = dict(v.split("=", 1) for flag, v in zip(argv, argv[1:]) if flag == "--set")
    secrets: Dict[str, str] = {}
    _flatten(json.loads((seen / "secrets").read_text()), "", secrets)
    # The command shown names the file: no secret value's key is on it.
    assert not [k for k in secrets if k in result.text], result.text
    return {**values, **secrets}


def _flatten(node: Dict[str, Any], prefix: str, into: Dict[str, str]) -> None:
    for key, value in node.items():
        if isinstance(value, dict):
            _flatten(value, f"{prefix}{key}.", into)
        else:
            into[prefix + key] = value


def outcomes_read_with(values: Dict[str, str], execution_id: str) -> Dict[str, str]:
    """Job -> outcome of a run, read with the endpoint, user, password and database that
    the chart was given."""
    response = httpx.post(
        values["clickhouse.endpoint"],
        params={"default_format": "JSONEachRow", "param_id": execution_id},
        content=f"SELECT job_id, outcome FROM {values['clickhouse.database']}.job_outcomes "
        "FINAL WHERE execution_id = {id:String}",
        auth=(values["clickhouse.users.writer"], values["clickhouse.writerPassword"]),
        timeout=30,
        trust_env=False,
    )
    assert response.status_code == 200, response.text
    rows = [json.loads(line) for line in response.text.splitlines() if line]
    return {str(row["job_id"]): str(row["outcome"]) for row in rows}
