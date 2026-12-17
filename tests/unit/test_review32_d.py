"""Review 32, part D: the scaffolded pipeline's pointer to the transformation file.

The starter pipeline (``templates/pipeline_template.py``) told the reader to see
``src/transformations/example_transformation.py``, a file ``reflowfy init`` never writes;
the file it writes is ``example_transform.py``.
"""

from pathlib import Path

import pytest
from typer.testing import CliRunner

from reflowfy.cli.main import app

POINTER = "see src/transformations/example_transform.py"


def test_the_scaffolded_pipeline_points_at_the_transformation_file_init_writes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)

    result = CliRunner().invoke(
        app, ["init", ".", "--name", "r32d_project", "--no-lock", "--agent", "none"]
    )

    assert result.exit_code == 0, result.output
    starter = (tmp_path / "src" / "pipelines" / "r32d_project.py").read_text()
    assert POINTER in starter, starter
    assert "example_transformation.py" not in starter, starter
    # The file it points at exists and shows what the comment says: raising PipelineError.
    pointed = tmp_path / "src" / "transformations" / "example_transform.py"
    assert "raise PipelineError(" in pointed.read_text()
