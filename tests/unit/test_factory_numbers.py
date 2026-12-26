"""The row that scripts/factory_numbers.py adds at a release."""

from scripts import factory_numbers


def test_the_row_counts_what_happened_since_the_last_release():
    pulls = [
        {"body": "x\nGates: 1 review rounds, 30 minutes\ny"},
        {"body": "Gates: 2 review rounds, 60 minutes"},
        {"body": None},
    ]
    runs = [{"conclusion": "failure"}, {"conclusion": "success"}, {"conclusion": None}]
    bugs = [{"number": 1}, {"number": 2, "pull_request": {}}]
    assert factory_numbers.row("1.4.0", pulls, runs, bugs) == (
        "| 1.4.0 | 3 (2) | 1 | 1.5 | 45.0 | 1 of 3 |"
    )


def test_no_numbers_are_not_zero():
    assert "| – | – |" in factory_numbers.row("1.4.0", [], [], [])


def test_pull_requests_are_read_until_the_last_release(monkeypatch):
    asked = []

    def api(path):
        asked.append(path)
        merged = "2026-02-01" if len(asked) == 1 else "2026-01-01"
        return [{"merged_at": merged, "updated_at": merged}] * 99 + [
            {"merged_at": None, "updated_at": merged}
        ]

    monkeypatch.setattr(factory_numbers, "api", api)
    assert len(factory_numbers.merged_since("o/r", "2026-01-15")) == 99
    assert len(asked) == 2
