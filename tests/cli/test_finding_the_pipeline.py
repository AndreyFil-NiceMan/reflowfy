"""Plan row 4: `reflowfy test` finds the pipeline by name or by path."""

import pytest

from tests.cli import pipelines as P


@pytest.fixture
def proj(project):
    project.write_pipeline("record_seen", P.RECORDER, folder="transformations")
    project.write_pipeline("plain", P.PLAIN)
    return project


def test_by_name(proj):
    result = proj.cli("test", "plain", "--no-input", "--dry-run")
    assert result.code == 0, str(result)
    assert "Test complete: 3 records" in result.out


@pytest.mark.parametrize(
    "target", ["src/pipelines/plain.py", "./src/pipelines/plain.py", "{abs}/src/pipelines/plain.py"]
)
def test_by_path_inside_the_project(proj, target):
    result = proj.cli("test", target.format(abs=proj.path), "--no-input", "--dry-run")
    assert result.code == 0, str(result)
    assert "Testing plain" in result.out


def test_from_the_root_as_from_inside_src(proj):
    """What works inside src/ works in the root: the short path, and a name that a folder of
    the root has too."""
    (proj.path / "plain").mkdir()
    for target in ("pipelines/plain.py", "plain"):
        for cwd in (proj.path, proj.path / "src"):
            result = proj.cli("test", target, "--no-input", "--dry-run", cwd=cwd)
            assert result.code == 0, str(result)
            assert "Testing plain" in result.out


def test_by_path_from_a_subfolder(proj):
    """Run from src/pipelines: discovery still finds the project (and its transformations)."""
    result = proj.cli(
        "test", "plain.py", "--no-input", "--dry-run", cwd=proj.path / "src/pipelines"
    )
    assert result.code in (0, 1), str(result)
    # Not a crash, and when it fails it says why, not a traceback.
    assert "Traceback" not in result.text


def test_a_pipeline_in_a_package_subfolder(proj):
    proj.write("src/pipelines/team_a/__init__.py", "")
    proj.write_pipeline("nested", P.PLAIN.replace('"plain"', '"nested"'), folder="pipelines/team_a")
    for target in ("nested", "src/pipelines/team_a/nested.py"):
        result = proj.cli("test", target, "--no-input", "--dry-run")
        assert result.code == 0, str(result)
        assert "Testing nested" in result.out


def test_by_path_outside_the_project(proj, tmp_path):
    outside = tmp_path / "elsewhere" / "solo.py"
    outside.parent.mkdir()
    outside.write_text(P.PLAIN.replace('"plain"', '"solo"'))
    result = proj.cli("test", str(outside), "--no-input", "--dry-run")
    assert result.code == 0, str(result)
    assert "Testing solo" in result.out


def test_unknown_name_lists_the_registered_ones(proj):
    result = proj.cli("test", "nope", "--no-input")
    assert result.code == 1, str(result)
    assert "No pipeline named 'nope'" in result.out
    assert "my_pipeline" in result.out and "plain" in result.out


def test_missing_file(proj):
    result = proj.cli("test", "src/pipelines/missing.py", "--no-input")
    assert result.code == 1, str(result)
    assert "File not found" in result.out


def test_a_file_that_fails_to_import_shows_the_error(proj, tmp_path):
    broken = tmp_path / "broken.py"
    broken.write_text("import definitely_not_a_module_xyz\n")
    result = proj.cli("test", str(broken), "--no-input")
    assert result.code == 1, str(result)
    assert "definitely_not_a_module_xyz" in result.out


def test_a_project_module_that_fails_to_import_does_not_hide_the_rest(proj):
    proj.write_pipeline("broken", "raise RuntimeError('boom at import')\n")
    result = proj.cli("test", "plain", "--no-input", "--dry-run")
    assert "boom at import" in result.text, str(result)


TWO = P.PLAIN.replace('"plain"', '"first"') + '\n\nclass Second(Plain):\n    name = "second"\n'


def test_two_pipelines_in_a_file_no_input_refuses(proj):
    proj.write_pipeline("two", TWO)
    result = proj.cli("test", "src/pipelines/two.py", "--no-input")
    assert result.code == 2, str(result)  # a usage error, like a missing --no-input param
    assert "2 pipelines in that file" in result.out
    assert "second" in result.out


def test_two_pipelines_in_a_file_the_prompt_picks_one(proj):
    proj.write_pipeline("two", TWO)
    # Pick 2, then Enter through the parameter prompts.
    result = proj.cli("test", "src/pipelines/two.py", "--dry-run", input="2\n" + "\n" * 10)
    assert result.code == 0, str(result)
    assert "Testing second" in result.out


def test_a_pipeline_whose_init_raised_says_why(proj):
    proj.write_pipeline(
        "bad_init",
        P.PLAIN.replace('"plain"', '"bad_init"').replace(
            'name = "bad_init"\n',
            'name = "bad_init"\n\n    def __init__(self) -> None:\n'
            '        raise RuntimeError("missing API key")\n',
        ),
    )
    result = proj.cli("test", "bad_init", "--no-input")
    assert result.code == 1, str(result)
    assert "missing API key" in result.text


def test_a_broken_file_is_named_in_one_line_and_traced_with_v(proj):
    proj.write_pipeline("broken", "import definitely_not_a_module_xyz\n")
    for command in (["test", "plain", "--no-input", "--dry-run"], ["validate"]):
        result = proj.cli(*command)
        assert result.code == 1, str(result)
        assert "No module named 'definitely_not_a_module_xyz'" in result.text
        assert "Traceback" not in result.text, str(result)
    debug = proj.cli("validate", env={"LOG_LEVEL": "DEBUG"})
    assert debug.code == 1 and "Traceback" in debug.text, str(debug)
    traced = proj.cli("test", "plain", "--no-input", "--dry-run", "-v")
    assert traced.code == 1 and "Traceback" in traced.text, str(traced)


def test_a_pipeline_reads_its_secret_from_env_pipelines(proj):
    proj.write_pipeline("plain", 'from reflowfy import secret\nsecret("CLI_OWN_TOKEN")\n' + P.PLAIN)
    missing = proj.cli("test", "plain", "--no-input", "--dry-run")
    assert missing.code == 1 and "CLI_OWN_TOKEN" in missing.text, str(missing)
    (proj.path / ".env.pipelines").write_text("CLI_OWN_TOKEN=abc\n")
    assert proj.cli("test", "plain", "--no-input", "--dry-run").code == 0
