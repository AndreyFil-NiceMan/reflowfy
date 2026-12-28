"""`core/text_file.write_file`: the files the package puts into a user's project."""

import subprocess
import sys
from pathlib import Path

import pytest

from reflowfy.core.text_file import write_file

#: A file may grow to 1000 bytes only: writing stops half way, as on a full disk.
FULL_DISK = """
import resource, signal, sys
from pathlib import Path
from reflowfy.core.text_file import write_file
signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
resource.setrlimit(resource.RLIMIT_FSIZE, (1000, 1000))
try:
    write_file(Path(sys.argv[1]), "x" * 5000)
except OSError as exc:
    print(exc.filename, exc)
"""


def test_the_text_is_utf_8_with_plain_line_ends(tmp_path: Path) -> None:
    write_file(tmp_path / "a.txt", "é —\nb\n")
    assert (tmp_path / "a.txt").read_bytes() == "é —\nb\n".encode("utf-8")


@pytest.mark.parametrize("there", [False, True])
def test_a_disk_that_fills_up_names_the_file_and_leaves_no_half(
    tmp_path: Path, there: bool
) -> None:
    """The error had no file name, and the next `init` kept the half as the user's own file."""
    path = tmp_path / "a.txt"
    if there:
        path.write_text("the user's")

    done = subprocess.run(
        [sys.executable, "-c", FULL_DISK, str(path)], capture_output=True, text=True
    )

    assert done.stdout.startswith(f"{path} [Errno 27]"), done.stdout + done.stderr
    assert path.exists() is there


def test_a_failed_write_is_reported_in_this_process_too(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Full:
        def __enter__(self) -> "Full":
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def write(self, text: str) -> None:
            raise OSError(28, "No space left on device")

    def opened(path: Path, *_: object, **__: object) -> Full:
        path.touch()
        return Full()

    for name, there in (("new", False), ("old", True)):
        path = tmp_path / name
        if there:
            path.touch()
        with monkeypatch.context() as full:
            full.setattr(Path, "open", opened)
            with pytest.raises(OSError, match="No space left") as caught:
                write_file(path, "text")
        assert caught.value.filename == str(path)
        assert path.exists() is there
