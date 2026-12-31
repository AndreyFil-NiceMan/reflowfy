# How each release went

## Before a release

`uv run python scripts/fault_trial.py --since <last release>` puts small faults in the lines changed
since then and names the ones no unit test noticed (about 7 minutes). The first trial, 2026-12-26,
on 20 files changed since 1.2.0: 147 of 160 noticed; of the 13 others 7 were missing tests, now
written, and 6 changed nothing a user could see.

## The numbers

A row per release, added by `python3 scripts/factory_numbers.py --since <last release> --release
<this one>`. In brackets: the pull requests whose description has a `Gates:` line, which the two
means are over. Bugs are the GitHub issues labelled `bug` opened since the last release.

| Release | Pull requests | Bugs found after merging | Review rounds per PR | Gate minutes per PR | Main red |
|---|---|---|---|---|---|
| 1.3.1 | 29 (15) | 3 | 2.3 | 49.7 | 3 of 25 |
| 1.3.2 | 46 (46) | 9 | 2.5 | 48.2 | 0 of 46 |
| 1.3.3 | 3 (3) | 1 | 2.3 | 30.0 | 0 of 3 |
| 1.3.4 | 2 (2) | 0 | 2.0 | 35.5 | 0 of 2 |
| 1.3.5 | 3 (3) | 0 | 1.0 | 15.3 | 0 of 3 |
| 1.4.0 | 5 (5) | 2 | 2.4 | 27.4 | 0 of 5 |
| 1.4.1 | 1 (1) | 0 | 0.0 | 0.0 | 0 of 1 |
