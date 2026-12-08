"""Coercion of string parameter values into their declared types.

Strings arrive from every entry point — the CLI's `--param key=value` and its
prompts, and JSON bodies posted to /run — so a list parameter must end up a
list whatever shape the string took.
"""

from reflowfy.core.abstract_pipeline import PipelineParameter


def list_param() -> PipelineParameter:
    return PipelineParameter(name="ids", param_type=list, required=True)


def test_json_list_is_parsed():
    assert list_param().coerce("[1, 2, 3]") == [1, 2, 3]


def test_comma_separated_becomes_a_list():
    assert list_param().coerce("7,8") == ["7", "8"]


def test_single_value_becomes_a_one_element_list():
    # Regression: a bare scalar is valid JSON, so "3" used to parse as the int 3
    # and hand the pipeline a non-iterable for a list parameter.
    assert list_param().coerce("3") == ["3"]


def test_single_non_numeric_value_becomes_a_one_element_list():
    assert list_param().coerce("abc") == ["abc"]


def test_json_scalar_true_is_not_mistaken_for_a_list():
    assert list_param().coerce("true") == ["true"]


def test_whitespace_is_trimmed_and_blanks_dropped():
    assert list_param().coerce(" 7 , , 8 ") == ["7", "8"]


def test_already_a_list_passes_through():
    assert list_param().coerce([1, 2]) == [1, 2]


def test_space_separated_becomes_a_list():
    assert list_param().coerce("1 2 3") == ["1", "2", "3"]


def test_commas_win_over_spaces():
    # A value may hold a space when commas separate them.
    assert list_param().coerce("New York, Paris") == ["New York", "Paris"]


def test_brackets_around_a_plain_list_are_dropped():
    assert list_param().coerce("[a, b, c]") == ["a", "b", "c"]


def test_quotes_around_values_are_dropped():
    assert list_param().coerce("['a', \"b\"]") == ["a", "b"]


def test_empty_brackets_are_an_empty_list():
    assert list_param().coerce("[ ]") == []


def test_one_json_object_is_a_list_of_one():
    assert list_param().coerce('{"id": 1, "name": "a"}') == [{"id": 1, "name": "a"}]


def test_objects_separated_by_commas_are_a_list():
    assert list_param().coerce('{"id": 1}, {"id": 2}') == [{"id": 1}, {"id": 2}]


def test_python_style_objects_are_read_as_literals():
    assert list_param().coerce("[{'id': 1}]") == [{"id": 1}]
    assert list_param().coerce("{'id': 1, 'ok': True}") == [{"id": 1, "ok": True}]


def test_a_broken_object_is_not_split_into_fragments():
    # Left a string, so validation reports it instead of the pipeline getting pieces.
    assert list_param().coerce('{"id": 1') == '{"id": 1'
    assert list_param().validate(list_param().coerce('{"id": 1')) is not None


def test_a_bracketed_plain_list_is_not_taken_for_objects():
    assert list_param().coerce("[a, b]") == ["a", "b"]


def test_quotes_around_plain_values_are_dropped():
    assert list_param().coerce("'a', \"b\"") == ["a", "b"]
