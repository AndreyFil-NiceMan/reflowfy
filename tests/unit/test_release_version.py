"""The package version and the Helm chart's are released together and must agree."""

import re
from pathlib import Path

import reflowfy

CHART = Path(reflowfy.__file__).parent / "helm" / "reflowfy" / "Chart.yaml"


def _chart_field(name: str) -> str:
    match = re.search(rf'^{name}:\s*"?([^"\s]+)"?\s*$', CHART.read_text(), re.MULTILINE)
    assert match, f"{name} missing from {CHART}"
    return match.group(1)


def test_the_version_is_a_release_number() -> None:
    assert re.fullmatch(r"\d+\.\d+\.\d+", reflowfy.__version__)


def test_the_chart_version_is_the_package_version() -> None:
    assert _chart_field("version") == reflowfy.__version__


def test_the_chart_app_version_is_the_package_version() -> None:
    assert _chart_field("appVersion") == reflowfy.__version__


def test_this_tree_releases_1_1_16() -> None:
    assert reflowfy.__version__ == "1.1.16"
