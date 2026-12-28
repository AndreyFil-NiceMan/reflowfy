"""The other `reflowfy` commands, run as a user runs them in a scaffolded project.

`new` (every component, then the project's pytest on what it wrote), `init` again and
with its options, `docs`, `skill install`, `build` and `run` with the real Docker,
`check` and `deploy` up to the cluster (kubectl/helm/oc stand-ins on PATH answer for
it: there is no cluster here), and the interactive parameter prompts of `test`.
"""

import json
import shutil
import stat
import subprocess
import uuid
from pathlib import Path
from typing import Dict

import pytest

from tests.cli.conftest import run
from tests.e2e.cli import cov_a_project as P


def flat(result) -> str:
    return " ".join(result.text.split())


# ------------------------------------------------------------------ new


def test_new_writes_every_component_and_its_tests_run(project):
    hints = {}
    for args in (
        ("pipeline", "cov_a_orders"),
        ("pipeline", "cov_a_pushed", "--push"),
        ("source", "cov_a_src"),
        ("destination", "cov_a_dst"),
        ("transformation", "cov_a_step"),
    ):
        made = project.cli("new", *args)
        assert made.code == 0, str(made)
        hints[args[1]] = flat(made)
    # `new pipeline` says what is left to write (a push pipeline has no source to write).
    assert (
        "Next: implement define_source and define_destination: they raise" in hints["cov_a_orders"]
    ), hints["cov_a_orders"]
    assert "Next: implement define_destination: they raise" in hints["cov_a_pushed"]
    assert "Next: implement" not in hints["cov_a_src"]

    assert (project.path / "src/pipelines/cov_a_orders.py").exists()
    assert (project.path / "src/sources/cov_a_src.py").exists()
    assert (project.path / "src/destinations/cov_a_dst.py").exists()
    assert (project.path / "src/transformations/cov_a_step.py").exists()

    again = project.cli("new", "pipeline", "cov_a_orders")
    assert again.code == 1 and "already exists" in flat(again), str(again)
    for kind, name in (
        ("source", "cov_a_src"),
        ("destination", "cov_a_dst"),
        ("transformation", "cov_a_step"),
    ):
        exists = project.cli("new", kind, name)
        assert exists.code == 1, str(exists)
        bad = project.cli("new", kind, "1-bad")
        assert bad.code == 2 and "is not a valid" in flat(bad), str(bad)
    bad = project.cli("new", "pipeline", "class")
    assert bad.code == 2, str(bad)

    # The starter tests `new pipeline` wrote are strict xfails: the pipelines do
    # nothing yet, so the project's suite passes as written.
    tests = [p.name for p in (project.path / "tests").glob("test_cov_a_*.py")]
    assert sorted(tests) == ["test_cov_a_orders.py", "test_cov_a_pushed.py"], tests
    suite = project.pytest("tests/test_cov_a_orders.py", "tests/test_cov_a_pushed.py")
    assert suite.code == 0, str(suite)
    assert "xfailed" in suite.text, str(suite)

    # The generated pipeline, source, destination and step all import and register.
    listed = project.cli("test", "cov_a_orders", "--no-input", "--dry-run")
    assert "cov_a_orders" in flat(listed), str(listed)


# ------------------------------------------------------------------ init


def test_init_again_keeps_the_users_files(project):
    pipeline = project.path / "src/pipelines/my_pipeline.py"
    pipeline.write_text(pipeline.read_text() + "\n# mine\n")
    again = project.cli("init", ".", "--no-lock", "--agent", "none")
    assert again.code == 0, str(again)
    assert "Kept existing pipeline" in flat(again) and ".env already exists" in flat(again)
    for folder in ("pipelines", "sources", "destinations", "transformations", "queries"):
        assert f"✔ Exists src/{folder}/" in flat(again), str(again)
        assert f"Created src/{folder}/" not in flat(again), str(again)
    assert "Coding agents: none set up (reflowfy skill install adds them)." in flat(again)
    assert pipeline.read_text().endswith("# mine\n")


def test_init_options(tmp_path, cli_command, base_env):
    bad_agent = run([*cli_command, "init", "p1", "--agent", "vim"], tmp_path, base_env)
    assert bad_agent.code == 2 and "--agent must be one of" in flat(bad_agent), str(bad_agent)
    bad_name = run([*cli_command, "init", "p2", "--name", "9lives"], tmp_path, base_env)
    assert bad_name.code == 2, str(bad_name)

    # uv offline: `uv lock` cannot resolve, so init warns and still finishes.
    offline = run(
        [*cli_command, "init", "p3", "--name", "cov_a_first", "--agent", "opencode"],
        tmp_path,
        {**base_env, "UV_OFFLINE": "1"},
    )
    assert offline.code == 0, str(offline)
    assert "`uv lock` failed" in flat(offline) or "Created uv.lock" in flat(offline), str(offline)
    assert (tmp_path / "p3/src/pipelines/cov_a_first.py").exists()
    assert (tmp_path / "p3/.opencode/skills/reflowfy").is_dir()

    # No uv on PATH at all.
    no_uv = {**base_env, "PATH": "/usr/bin:/bin"}
    without = run([*cli_command, "init", "p4", "--agent", "claude"], tmp_path, no_uv)
    assert without.code == 0, str(without)
    assert "uv not found" in flat(without), str(without)

    docs = ["--docs-url", "https://docs.example.com"]
    pointed = run([*cli_command, "init", "p5", "--no-lock", *docs], tmp_path, base_env)
    assert pointed.code == 0, str(pointed)
    assert "the docs over MCP from https://docs.example.com/mcp" in flat(pointed), str(pointed)


# ------------------------------------------------------------------ docs / skill


def test_docs_and_skill(project):
    # `reflowfy docs` was removed (2026-12-14): the pages are served by the docs
    # site's MCP server, so it is an unknown command like any other.
    assert project.cli("docs").code == 2

    target = project.path / "agent"
    target.mkdir()
    for agent in ("claude", "opencode", "both"):
        installed = project.cli("skill", "install", str(target), "--agent", agent)
        assert installed.code == 0, str(installed)
    assert "already exists, kept" in flat(installed), str(installed)
    forced = project.cli("skill", "install", str(target), "--force")
    assert forced.code == 0, str(forced)
    assert project.cli("skill", "install", str(target), "--agent", "x").code == 2
    assert project.cli("skill", "install", str(project.path / "nope")).code == 2


# ------------------------------------------------------------------ build / run (real Docker)


def _scratch_dockerfiles(path: Path) -> None:
    """Dockerfiles that build in a moment with nothing to pull."""
    for service in ("api", "reflow-manager", "worker"):
        (path / f"Dockerfile.{service}").write_text(
            f"FROM scratch\nLABEL cov_a.service={service}\n"
        )


@pytest.mark.skipif(shutil.which("docker") is None, reason="needs docker")
def test_build(project):
    registry = "localhost:5999"
    tag = f"cov-a-{uuid.uuid4().hex[:8]}"
    images = [
        f"{registry}/cov_a/{name}:{tag}"
        for name in ("reflowfy-api", "reflowfy-reflow-manager", "reflowfy-worker")
    ]

    no_registry = project.cli("build", "--no-push")
    assert no_registry.code == 1 and "Registry is required" in flat(no_registry), str(no_registry)

    no_lock = project.cli("build", "--registry", registry, "--no-push")
    assert no_lock.code == 1 and "uv.lock" in flat(no_lock), str(no_lock)

    (project.path / "uv.lock").write_text("version = 1\n")
    _scratch_dockerfiles(project.path)
    try:
        built = project.cli(
            "build", "--registry", registry, "--project", "cov_a", "--tag", tag, "--no-push"
        )
        assert built.code == 0, str(built)
        for image in images:
            assert (
                subprocess.run(
                    ["docker", "image", "inspect", image], capture_output=True
                ).returncode
                == 0
            )

        # Pushing to a registry nobody runs fails, and says which image.
        pushed = project.cli("build", "--registry", registry, "--project", "cov_a", "--tag", tag)
        assert pushed.code == 1 and "Failed to build/push" in flat(pushed), str(pushed)

        # Default tags: latest and the version; no src/pipelines warns.
        shutil.rmtree(project.path / "src/pipelines")
        latest = project.cli("build", "--registry", registry, "--project", "cov_a", "--no-push")
        assert latest.code == 0 and "No 'src/pipelines/' folder" in flat(latest), str(latest)
    finally:
        out = subprocess.run(
            ["docker", "images", "--format", "{{.Repository}}:{{.Tag}}", f"{registry}/cov_a/*"],
            capture_output=True,
            text=True,
        ).stdout.split()
        if out:
            subprocess.run(["docker", "image", "rm", "-f", *out], capture_output=True)


@pytest.mark.skipif(shutil.which("docker") is None, reason="needs docker")
def test_run_with_a_compose_file_of_its_own(project):
    """`reflowfy run` on a compose project that only answers to its own name."""
    name = f"cov-a-{uuid.uuid4().hex[:8]}"
    (project.path / "docker-compose.yml").write_text(
        f"name: {name}\nservices:\n  cov_a_dummy:\n    image: cov-a-no-such-image:never\n"
        "    pull_policy: never\n"
    )
    env = {"COMPOSE_PROJECT_NAME": name}
    try:
        no_lock = project.cli("run", "--build", env=env)
        assert no_lock.code == 1 and "uv.lock" in flat(no_lock), str(no_lock)

        (project.path / "uv.lock").write_text("version = 1\n")
        up = project.cli("run", "--build", "-d", env=env)
        assert up.code != 0, str(up)
        assert "docker compose up failed" in flat(up) or "Build" in flat(up), str(up)

        detached = project.cli("run", "-d", env=env)
        assert detached.code != 0 and "docker compose up failed" in flat(detached), str(detached)
    finally:
        subprocess.run(
            ["docker", "compose", "-p", name, "down", "--remove-orphans"],
            cwd=project.path,
            capture_output=True,
        )


# ------------------------------------------------------------------ check / deploy


def _tools(tmp_path: Path, **scripts: str) -> Dict[str, str]:
    """A PATH whose kubectl/helm/oc are the given shell bodies (no cluster here)."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    for tool, body in scripts.items():
        path = bin_dir / tool
        path.write_text(f"#!/bin/sh\n{body}\n")
        path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return {"PATH": f"{bin_dir}:/usr/bin:/bin"}


def test_check(project, tmp_path):
    # An empty directory, not /usr/bin:/bin: runner images may ship kubectl there.
    nothing = tmp_path / "empty-bin"
    nothing.mkdir()
    missing = project.cli("check", env={"PATH": str(nothing)})
    assert missing.code == 1 and "'kubectl' was not found" in flat(missing), str(missing)
    ok = project.cli("check", env=_tools(tmp_path, kubectl='echo "pods: $@"'))
    assert ok.code == 0 and "app.kubernetes.io/instance=reflowfy" in ok.out, str(ok)
    failing = project.cli("check", env=_tools(tmp_path / "f", kubectl="exit 3"))
    assert failing.code == 3 and "kubectl failed" in flat(failing), str(failing)


DEPLOY = ["deploy", "--registry", "reg.local", "--kafka", "k1:9092,k2:9092"]


def test_deploy_validation(project, tmp_path):
    env = {"PATH": "/usr/bin:/bin"}
    no_registry = project.cli("deploy", env=env, cwd=tmp_path)
    assert no_registry.code == 1 and "No .env file found" in flat(no_registry), str(no_registry)
    no_kafka = project.cli("deploy", "--registry", "r", env=env, cwd=tmp_path)
    assert no_kafka.code == 1 and "Kafka is required" in flat(no_kafka), str(no_kafka)
    sasl = project.cli(
        *DEPLOY, "--kafka-sasl", env={**env, "KAFKA_SASL_PASSWORD": ""}, cwd=tmp_path
    )
    assert sasl.code == 1 and "no password was provided" in flat(sasl), str(sasl)
    route = project.cli(*DEPLOY, "--no-kafka-sasl", "--pg-route", env=env, cwd=tmp_path)
    assert route.code == 1 and "--pg-route requires" in flat(route), str(route)
    no_db = project.cli(*DEPLOY, "--no-kafka-sasl", "--no-deploy-postgres", env=env, cwd=tmp_path)
    assert no_db.code == 1 and "DATABASE_URL is required" in flat(no_db), str(no_db)
    bad_db = project.cli(
        *DEPLOY,
        "--no-kafka-sasl",
        "--no-deploy-postgres",
        env={**env, "DATABASE_URL": "postgresql://u:p@[::1/x"},
        cwd=tmp_path,
    )
    assert bad_db.code == 1 and "Failed to parse DATABASE_URL" in flat(bad_db), str(bad_db)


def test_deploy_builds_the_helm_command(project, tmp_path):
    """Everything up to running helm, with every option: the command is printed with
    secrets masked; then helm missing, failing, and succeeding without `oc`."""
    args = [
        *DEPLOY,
        "--kafka-sasl",
        "--kafka-username",
        "svc",
        "--kafka-password",
        "kafka-pw-cov-a",
        "--image-pull-secret",
        "pull",
        "--postgres-image",
        "myrepo/postgres:14",
        "--postgres-password",
        "pg-pw-cov-a",
        "--pg-route",
        "--keda",
        "--tag",
        "1.2.3",
        "--log-destination",
        "elastic",
        "--elastic-log-url",
        "http://es:9200",
        "--elastic-log-username",
        "u",
        "--elastic-log-password",
        "es-pw-cov-a",
    ]
    work = tmp_path / "work"  # no .env: only the options count
    work.mkdir()
    no_helm = project.cli(*args, cwd=work, env={"PATH": "/usr/bin:/bin"})
    assert no_helm.code == 1 and "'helm' was not found" in flat(no_helm), str(no_helm)
    # One argument per line, with `\` continuations.
    shown = " ".join(flat(no_helm).replace("\\", " ").split())
    # The secrets go to helm in a values file; the command shown names the file.
    assert "-f <secret values file>" in shown, shown
    for secret in ("kafka-pw-cov-a", "pg-pw-cov-a", "es-pw-cov-a"):
        assert secret not in shown, shown
    assert "kafka.sasl.password" not in shown, shown
    assert "postgresql.image.repository=myrepo/postgres" in shown, shown
    assert "worker.keda.enabled=true" in shown and "postgresql.route.enabled=true" in shown

    failing = project.cli(*args, cwd=work, env=_tools(tmp_path / "a", helm="exit 1"))
    assert failing.code == 1 and "Deployment failed" in flat(failing), str(failing)

    no_oc = project.cli(*args, cwd=work, env=_tools(tmp_path / "b", helm="exit 0"))
    assert no_oc.code == 0 and "'oc' command not found" in flat(no_oc), str(no_oc)

    # What helm itself is handed: the passwords in a file of its own, not in its argv.
    seen = tmp_path / "seen"
    seen.mkdir()
    capture = (
        f'echo "$@" > {seen}/argv; '
        "while [ $# -gt 0 ]; do "
        f'if [ "$1" = "-f" ]; then echo "$2" > {seen}/path; cat "$2" > {seen}/values; '
        f'stat -c %a "$2" > {seen}/mode; fi; '
        "shift; done; exit 0"
    )
    captured = project.cli(*args, cwd=work, env=_tools(tmp_path / "e", helm=capture, oc="exit 0"))
    assert captured.code == 0, str(captured)
    argv = (seen / "argv").read_text()
    for secret in ("kafka-pw-cov-a", "pg-pw-cov-a", "es-pw-cov-a"):
        assert secret not in argv, argv
    values = json.loads((seen / "values").read_text())
    assert values["kafka"]["sasl"]["password"] == "kafka-pw-cov-a"
    assert values["postgresql"]["auth"]["password"] == "pg-pw-cov-a"
    assert values["postgresql"]["auth"]["postgresPassword"] == "pg-pw-cov-a"
    assert values["observability"]["elasticLog"]["password"] == "es-pw-cov-a"
    assert (seen / "mode").read_text().strip() == "600"
    assert not Path((seen / "path").read_text().strip()).exists()  # removed after helm ran

    oc = 'case "$2" in svc/reflowfy-api) echo AlreadyExists >&2; exit 1;; *) echo denied >&2; exit 1;; esac'
    routes = project.cli(
        *DEPLOY,
        "--no-kafka-sasl",
        "--no-deploy-postgres",
        "--kafka-existing-secret",
        "s",
        env={
            **_tools(tmp_path / "c", helm="exit 0", oc=oc),
            "DATABASE_URL": "postgresql://u:p@db/x",
        },
        cwd=work,
    )
    assert routes.code == 0, str(routes)
    assert "Could not create route reflowfy-manager: denied" in flat(routes), str(routes)

    all_routes = project.cli(
        *DEPLOY,
        "--kafka-sasl",
        "--kafka-existing-secret",
        "s",
        "--postgres-image",
        "postgres",
        env=_tools(tmp_path / "d", helm="exit 0", oc="exit 0"),
        cwd=work,
    )
    assert all_routes.code == 0 and "Routes created/verified" in flat(all_routes), str(all_routes)


# ------------------------------------------------------------------ test: prompts and lookup


def test_parameters_are_prompted_for(project):
    project.write_pipeline("cov_a_asks", P.PROMPTED)
    answers = "\n".join(["me", "abc", "5", "0.5", "n", "maybe", "", "2", "x,y"]) + "\n"
    asked = project.cli("test", "cov_a_asks", "--dry-run", "--json", input=answers)
    assert asked.code == 0, str(asked)
    assert asked.json["params"] == {
        "who": "me",
        "count": 5,
        "ratio": 0.5,
        "loud": False,
        "mode": "b",
        "tags": ["x", "y"],
    }, str(asked)
    shown = project.cli("test", "cov_a_asks", "--dry-run", input=answers)
    assert shown.code == 0, str(shown)
    assert "try again" in shown.out and "Please enter y or n" in shown.out, str(shown)


def test_parameter_flags_and_errors(project):
    project.write_pipeline("cov_a_asks", P.PROMPTED)

    def test(*args: str):
        return project.cli("test", *args, "--dry-run")

    missing = test("cov_a_asks", "--no-input")
    assert missing.code == 2 and "Required parameter 'who'" in flat(missing), str(missing)
    bad_flag = test("cov_a_asks", "--no-input", "-p", "who")
    assert bad_flag.code == 2 and "expects key=value" in flat(bad_flag), str(bad_flag)
    bad_type = test("cov_a_asks", "--no-input", "-p", "who=x", "-p", "count=many")
    assert bad_type.code == 2 and "--param count" in flat(bad_type), str(bad_type)
    extra = test("cov_a_asks", "--no-input", "-p", "who=x", "-p", "counts=5")
    assert extra.code == 2, str(extra)
    assert "--param counts: not a parameter of cov_a_asks — did you mean 'count'?" in flat(extra)
    pushed = test("cov_a_asks", "--no-input", "-p", "who=x", "-p", "records=1,2")
    assert pushed.code == 2 and "is not a PushPipeline" in flat(pushed), str(pushed)
    for limit in ("0", "-5"):
        assert test("cov_a_asks", "--no-input", "-p", "who=x", "--limit", limit).code == 2
    none_declared = test("cov_a_no_params", "-p", "x=1")
    assert none_declared.code == 0 and "declares no parameters" in flat(none_declared)
    assert "passing x through anyway" in flat(none_declared), str(none_declared)
    unknown = test("cov_a_nobody", "--no-input")
    assert unknown.code == 1 and "No pipeline named 'cov_a_nobody'" in flat(unknown), str(unknown)


def test_pipeline_by_file(project):
    path = project.write_pipeline("cov_a_asks", P.PROMPTED)
    rel = str(path.relative_to(project.path))

    several = project.cli("test", rel, "--no-input", "--dry-run")
    # Not naming one with --no-input is a usage error.
    assert several.code == 2 and "2 pipelines in that file" in flat(several), str(several)
    picked = project.cli("test", rel, "--dry-run", input="2\n")
    assert picked.code == 0 and "cov_a_no_params" in flat(picked), str(picked)
    wrong = project.cli("test", rel, "--dry-run", input="7\n")
    assert wrong.code == 1 and "Invalid choice" in flat(wrong), str(wrong)

    project.write("elsewhere/cov_a_empty.py", P.NOT_A_PIPELINE)
    empty = project.cli("test", "elsewhere/cov_a_empty.py", "--no-input")
    assert empty.code == 1 and "No pipelines found in the file" in flat(empty), str(empty)
    project.write("elsewhere/cov_a_broken.py", P.BROKEN)
    broken = project.cli("test", "elsewhere/cov_a_broken.py", "--no-input")
    assert broken.code == 1 and "Error loading pipeline file" in flat(broken), str(broken)
    gone = project.cli("test", "elsewhere/cov_a_gone.py", "--no-input")
    assert gone.code == 1 and "File not found" in flat(gone), str(gone)

    # A pipeline in a file outside the project's folders is imported on its own.
    project.write("elsewhere/cov_a_outside.py", P.OUTSIDE)
    outside = project.cli("test", "elsewhere/cov_a_outside.py", "--no-input", "--json")
    assert outside.code == 0 and outside.json["pipeline"] == "cov_a_outside", str(outside)


def test_deploy_passes_the_api_token_to_the_chart(project, tmp_path):
    """--api-token-secret names a Secret; --api-token goes in the secret values file,
    never in the command shown."""
    work = tmp_path / "work"
    work.mkdir()
    env = {"PATH": "/usr/bin:/bin"}  # no helm: the command is shown, then it stops
    deploy = [*DEPLOY, "--no-kafka-sasl"]

    named = project.cli(*deploy, "--api-token-secret", "cov-a-token-secret", cwd=work, env=env)
    shown = " ".join(flat(named).replace("\\", " ").split())
    assert named.code == 1 and "'helm' was not found" in shown, str(named)
    assert "--set auth.existingSecret=cov-a-token-secret" in shown, shown  # a name, no credential
    assert "No API token" not in shown, shown

    literal = project.cli(*deploy, "--api-token", " cov-a-t0ken ", cwd=work, env=env)
    shown = " ".join(flat(literal).replace("\\", " ").split())
    assert literal.code == 1 and "'helm' was not found" in shown, str(literal)
    assert "cov-a-t0ken" not in shown, shown
    assert "-f <secret values file>" in shown, shown
    assert "No API token" not in shown, shown


def test_deploy_to_rancher_needs_no_oc(project, tmp_path):
    """--platform kubernetes: helm gets the Ingress hosts and PostgreSQL's fsGroup, `oc` is
    never called, and the next steps are kubectl's. Settings may come from the project's .env."""
    work = tmp_path / "work"
    work.mkdir()
    (work / ".env").write_text(
        "DEPLOY_PLATFORM=kubernetes\nNAMESPACE=team\nINGRESS_API_HOST=api.lab\n"
        'INGRESS_MANAGER_HOST="manager.lab"\nINGRESS_CLASS=nginx\nINGRESS_TLS_SECRET=""\n'
    )
    called = tmp_path / "called"
    env = _tools(
        tmp_path,
        helm=f'echo "helm $@" >> {called}',
        oc=f'echo "oc $@" >> {called}',
        kubectl='echo "pods: $@"',
    )
    deploy = [*DEPLOY, "--no-kafka-sasl"]

    done = project.cli(*deploy, cwd=work, env=env)
    assert done.code == 0, str(done)
    ran = called.read_text()
    assert ran.startswith("helm ") and "oc expose" not in ran, ran
    for value in (
        "ingress.apiHost=api.lab",
        "ingress.managerHost=manager.lab",
        "ingress.className=nginx",
        "postgresql.primary.podSecurityContext.enabled=true",
    ):
        assert value in ran, ran
    assert "ingress.tlsSecret" not in ran, ran
    shown = flat(done)
    assert "kubectl get ingress -n team" in shown and "oc get" not in shown, shown
    assert "this deploy exposes api.lab and manager.lab" in shown, shown
    assert "http://api.lab" in shown and "http://manager.lab" in shown, shown

    # With a TLS secret the addresses are https, and the command shown names the secret.
    tls = project.cli(*deploy, "--ingress-tls-secret", "lab-tls", cwd=work, env=env)
    assert tls.code == 0 and "https://api.lab" in flat(tls), str(tls)
    assert "https://manager.lab" in flat(tls) and "ingress.tlsSecret=lab-tls" in flat(tls), str(tls)

    check = project.cli("check", cwd=work, env=env)
    assert check.code == 0 and "-n team" in check.out, str(check)

    # Without hosts: no Ingress, and how to reach the services without one.
    called.unlink()
    plain = tmp_path / "plain"
    plain.mkdir()
    no_hosts = project.cli(*deploy, "--platform", "kubernetes", cwd=plain, env=env)
    assert no_hosts.code == 0 and "ingress." not in called.read_text(), str(no_hosts)
    assert "kubectl port-forward -n reflowfy svc/reflowfy-api 8000:8000" in flat(no_hosts)
    assert "reachable by every pod" in flat(no_hosts), str(no_hosts)

    # What only one platform has is refused on the other, before helm runs.
    called.unlink()
    kubernetes = [*deploy, "--platform", "kubernetes"]
    route = project.cli(*kubernetes, "--pg-route", "--postgres-password", "x", cwd=plain, env=env)
    assert route.code == 1 and "creates an OpenShift Route" in flat(route), str(route)
    hosts = project.cli(*deploy, "--api-host", "api.lab", cwd=plain, env=env)
    assert hosts.code == 1 and "add --platform kubernetes" in flat(hosts), str(hosts)
    no_host = project.cli(*kubernetes, "--ingress-class", "nginx", cwd=plain, env=env)
    assert no_host.code == 1 and "An Ingress needs a host" in flat(no_host), str(no_host)
    assert not called.exists()


def test_deploy_keeps_the_disk_of_an_existing_database(project, tmp_path):
    """Kubernetes refuses another disk size on an existing database, so deploy asks the cluster
    for the one it has. What it cannot ask or understand is a warning, not a failure."""
    called = tmp_path / "called"
    deploy = [*DEPLOY, "--no-kafka-sasl", "--namespace", "team"]
    helm = f'echo "$@" >> {called}'
    size = "postgresql.primary.persistence.size"
    empty = tmp_path / "work"
    empty.mkdir()

    def run_with(name, **tools):
        called.unlink(missing_ok=True)
        env = _tools(tmp_path / name, helm=helm, **tools)
        env["PATH"] = str(tmp_path / name / "bin")  # no kubectl of the machine's own
        done = project.cli(*deploy, cwd=empty, env={**env, "HELM_KUBECONTEXT": "lab"})
        assert done.code == 0, str(done)
        return done, called.read_text()

    asks = 'case "$*" in *"reflowfy-postgresql -n team"*"--context lab"*) echo 1Gi;; esac'
    kept, ran = run_with("old", kubectl=asks)
    assert f"{size}=1Gi" in ran and "Keeping the database's 1Gi disk" in flat(kept), str(kept)
    new, ran = run_with("new", kubectl="exit 0")
    assert (
        size not in ran and "Keeping" not in flat(new) and "Could not check" not in flat(new)
    ), str(new)
    for name, body, reason in (
        ("denied", "echo forbidden >&2; exit 1", "(forbidden)"),
        ("odd", "echo pods", "(unexpected answer: pods)"),
    ):
        warned, ran = run_with(name, kubectl=body)
        assert size not in ran and reason in flat(warned), str(warned)
    none, ran = run_with("none")
    assert size not in ran and "neither kubectl nor oc" in flat(none), str(none)
    broken = tmp_path / "broken" / "bin"
    broken.mkdir(parents=True)
    (broken / "kubectl").write_text("#!/no/such/interpreter\n")
    (broken / "kubectl").chmod(0o755)
    failed, ran = run_with("broken")
    assert size not in ran and "(kubectl: FileNotFoundError)" in flat(failed), str(failed)
