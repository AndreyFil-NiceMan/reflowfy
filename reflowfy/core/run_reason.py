"""Why somebody started a run: optional free text given with it and kept on the execution.

A person's own words, so they are never logged: a log line says ``has_reason``.
"""

from typing import Annotated, Iterable, Optional

from pydantic import AfterValidator, StringConstraints

from reflowfy.core.secrets import mask_url_passwords_in_text

MAX_REASON_LENGTH = 500

#: The run route's query parameter. Not ``reason``, which a pipeline may declare itself.
RUN_REASON_PARAM = "run_reason"


def _as_kept(reason: Optional[str]) -> Optional[str]:
    # Masked before it is stored: cut or joined later, half a password could show.
    return mask_url_passwords_in_text(reason) or None


#: A reason in a request: trimmed, None when blank, refused past MAX_REASON_LENGTH, and
#: without the passwords of the URLs it quotes.
RunReason = Annotated[
    Optional[
        Annotated[str, StringConstraints(strip_whitespace=True, max_length=MAX_REASON_LENGTH)]
    ],
    AfterValidator(_as_kept),
]


def merge_reasons(reasons: Iterable[Optional[str]]) -> Optional[str]:
    """The distinct reasons of requests that became one run, cut to MAX_REASON_LENGTH."""
    merged = "; ".join(dict.fromkeys(reason for reason in reasons if reason))
    if len(merged) > MAX_REASON_LENGTH:
        merged = merged[: MAX_REASON_LENGTH - 1] + "…"
    return merged or None
