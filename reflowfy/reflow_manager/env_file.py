"""Reads the ``.env`` of this folder, or of the nearest one above, when it is imported.

``app`` imports it first, for the modules after it that read a setting as they are imported.
It is too late for what the package itself imports (``database`` with ``DATABASE_URL``, the
drive loop's tunables): those take their settings from the process's environment alone.
"""

from dotenv import find_dotenv, load_dotenv

# usecwd: without it the search starts at this package, which may be in another project's .venv.
load_dotenv(find_dotenv(usecwd=True))
