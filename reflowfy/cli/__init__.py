"""The ``reflowfy`` command-line tool."""

import os

#: Settings the user's shell gave, taken before the CLI loads the project's ``.env``. The
#: ``.env`` is written for the services (``LOG_JSON=true``, ...), and ``reflowfy test``
#: must not take a service's log format for the user's choice. Here, not in ``main``:
#: ``python -m reflowfy.cli.main`` runs that module as ``__main__``, under another name.
SHELL_ENV = frozenset(os.environ)
