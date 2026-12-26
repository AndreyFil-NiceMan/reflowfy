"""Reads the project's ``.env`` when this module is imported.

``app`` imports it first, for the modules after it that read a setting as they are imported.
It is too late for what the package itself imports (``database`` with ``DATABASE_URL``, the
drive loop's tunables): those take their settings from the process's environment alone.
"""

from dotenv import load_dotenv

load_dotenv()
