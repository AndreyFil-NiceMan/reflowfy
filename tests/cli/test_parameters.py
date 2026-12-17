"""Plan row 5: `reflowfy test` parameters, from flags and from prompts."""

import pytest

from tests.cli import pipelines as P


@pytest.fixture
def proj(project):
    project.write_pipeline("record_seen", P.RECORDER, folder="transformations")
    project.write_pipeline("plain", P.PLAIN)
    project.write_pipeline("needs_day", P.REQUIRED)
    return project


def _params(proj):
    seen = proj.seen()
    assert seen, "the transformation never ran"
    return seen[0]["params"]


def run_plain(proj, *args, input=None):
    flags = [] if input is not None else ["--no-input"]
    result = proj.cli("test", "plain", "--dry-run", *flags, *args, input=input)
    assert result.code == 0, str(result)
    return _params(proj)


def test_typed_flags_are_coerced(proj):
    params = run_plain(proj, "-p", "count=2", "-p", "ratio=0.5", "-p", "loud=true", "-p", "mode=b")
    assert (params["count"], params["ratio"], params["loud"], params["mode"]) == (2, 0.5, True, "b")
    assert len(proj.seen()[0]["records"]) == 2


def test_defaults_fill_what_is_not_given(proj):
    params = run_plain(proj)
    assert params["count"] == 3 and params["mode"] == "a"
    assert "ratio" not in params and "loud" not in params


@pytest.mark.parametrize(
    "raw, expected",
    [
        ('["x", "y"]', ["x", "y"]),
        ("x,y", ["x", "y"]),
        ("x y", ["x", "y"]),
    ],
)
def test_lists(proj, raw, expected):
    assert run_plain(proj, "-p", f"tags={raw}")["tags"] == expected


def test_a_list_of_objects(proj):
    params = run_plain(proj, "-p", 'items={"a": 1},{"a": 2}')
    assert params["items"] == [{"a": 1}, {"a": 2}]


@pytest.mark.parametrize("flag", ["count=many", "ratio=x", "loud=maybe"])
def test_a_wrong_type_is_a_usage_error(proj, flag):
    result = proj.cli("test", "plain", "--no-input", "--dry-run", "-p", flag)
    assert result.code == 2, str(result)
    assert f"--param {flag.split('=')[0]}" in result.out


def test_a_malformed_flag_is_a_usage_error(proj):
    result = proj.cli("test", "plain", "--no-input", "-p", "count")
    assert result.code == 2, str(result)
    assert "--param expects key=value" in result.out


def test_a_required_param_missing_with_no_input(proj):
    result = proj.cli("test", "needs_day", "--no-input")
    assert result.code == 2, str(result)
    assert "Required parameter 'day' not supplied" in result.out


def test_a_required_param_given(proj):
    result = proj.cli("test", "needs_day", "--no-input", "--dry-run", "-p", "day=2026-01-01")
    assert result.code == 0, str(result)
    assert _params(proj)["day"] == "2026-01-01"


def test_an_undeclared_param_is_a_usage_error(proj):
    """A pipeline that declares its parameters never reads another, so a key it does not
    declare is a typo: exit 2, naming the closest one, before anything runs."""
    result = proj.cli("test", "plain", "--no-input", "--dry-run", "-p", "cuont=5")
    assert result.code == 2, str(result)
    assert "--param cuont: not a parameter of plain — did you mean 'count'?" in result.out
    assert "Parameters: count, items, loud, mode, ratio, tags" in result.out
    assert proj.seen() == []


def test_records_for_a_pipeline_that_is_not_a_push_pipeline(proj):
    result = proj.cli("test", "plain", "--no-input", "--dry-run", "-p", "records=1,2")
    assert result.code == 2, str(result)
    assert "plain is not a PushPipeline" in " ".join(result.out.split())
    assert proj.seen() == []


@pytest.mark.parametrize("limit", ["0", "-5"])
def test_a_limit_below_one_is_a_usage_error(proj, limit):
    result = proj.cli("test", "plain", "--no-input", "--dry-run", "--limit", limit)
    assert result.code == 2, str(result)
    assert proj.seen() == []


def test_a_value_outside_choices_is_refused_from_a_flag(proj):
    result = proj.cli("test", "plain", "--no-input", "--dry-run", "-p", "mode=c")
    assert result.code == 2, str(result)


def test_prompts_take_defaults_on_enter(proj):
    params = run_plain(proj, input="\n" * 10)
    assert params["count"] == 3 and params["mode"] == "a"
    assert "loud" not in params


def test_prompts_ask_again_after_a_wrong_type(proj):
    # count: "abc" is refused, then 2; the rest Enter.
    params = run_plain(proj, input="abc\n2\n" + "\n" * 10)
    assert params["count"] == 2


def test_prompt_answers(proj):
    # count, ratio, loud, mode, tags, items
    params = run_plain(proj, input="1\n0.25\ny\nb\nx,y\n\n")
    assert (params["count"], params["ratio"], params["loud"], params["mode"]) == (
        1,
        0.25,
        True,
        "b",
    )
    assert params["tags"] == ["x", "y"]


def test_no_input_never_prompts(proj):
    # Nothing on stdin: a prompt would hit EOF and abort.
    result = proj.cli("test", "plain", "--no-input", "--dry-run", input="")
    assert result.code == 0, str(result)
    assert "→ count" not in result.out
