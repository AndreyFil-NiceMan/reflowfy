"""The compose files of the repository, and the Prometheus and Grafana stack."""

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
STACK = ROOT / "deploy/observability"
SCAFFOLD = ROOT / "reflowfy/templates/docker-compose.yml"


def test_every_compose_file_builds_from_dockerfiles_that_exist():
    """The one in the root named three that had moved to the templates."""
    missing = []
    for path in [*ROOT.glob("docker-compose*.yml"), STACK / "docker-compose.yml"]:
        for name, service in yaml.safe_load(path.read_text())["services"].items():
            if "build" in service:
                dockerfile = path.parent / service["build"]["context"]
                dockerfile /= service["build"].get("dockerfile", "Dockerfile")
                if not dockerfile.exists():
                    missing.append(f"{path.name}: {name}: {dockerfile}")
    assert missing == []


def test_what_the_stack_mounts_is_in_its_folder():
    services = yaml.safe_load((STACK / "docker-compose.yml").read_text())["services"]
    assert set(services) == {"prometheus", "grafana"}
    mounts = [volume.split(":")[0] for each in services.values() for volume in each["volumes"]]
    assert [mount for mount in mounts if not (STACK / mount).exists()] == []


def test_prometheus_scrapes_the_ports_the_local_stack_publishes():
    services = yaml.safe_load(SCAFFOLD.read_text())["services"]
    prometheus = yaml.safe_load((STACK / "prometheus.yml").read_text())
    targets = {
        job["job_name"]: job["static_configs"][0]["targets"] for job in prometheus["scrape_configs"]
    }
    for job, service in (("reflowfy-api", "api"), ("reflowfy-manager", "reflow-manager")):
        published = services[service]["ports"][0].split(":")[0]
        assert targets[job] == [f"host.docker.internal:{published}"]
