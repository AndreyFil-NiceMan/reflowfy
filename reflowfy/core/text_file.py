"""Writes the files that the package puts into a user's project."""

from pathlib import Path


def write_file(path: Path, text: str) -> None:
    """Write ``text`` as UTF-8 with ``\\n`` line ends, whatever the machine's own are.

    An ``OSError`` always names the file, and leaves no half of a new one behind (a disk that
    fills up): the next run would keep it as the user's own.
    """
    new = not path.exists()
    file = path.open("w", encoding="utf-8", newline="\n")
    try:
        with file:
            file.write(text)
    except OSError as exc:  # unlike one of `open`, it has no file name
        if new:
            path.unlink()
        raise OSError(exc.errno, exc.strerror, str(path)) from exc
