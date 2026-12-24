"""Archaeologist: records of a push pipeline found in Elasticsearch."""

from typing import List

from reflowfy.contracts._base import Answer, Json, one_of


class SearchableSource(Answer):
    """An Elasticsearch the project reads: what a search takes from it is its address and
    login."""

    name: str
    kind: str = one_of(("function", "pipeline"), "A function of sources/, or a pipeline's source")
    url: str
    # The index it reads itself, as a suggestion; may be a template.
    index: str


class SearchableSources(Answer):
    """``GET /archaeologist/sources``. ``enabled`` false: this deployment turned it off."""

    enabled: bool
    sources: List[SearchableSource]


class FoundRecords(Answer):
    """``POST /archaeologist/search``: what a run of it would push. The first seven fields are
    what ``POST /archaeologist/run`` takes back as ``found``."""

    source: str
    index: str
    id_field: str
    # As searched: `now` in a date range is the time of the search.
    query: Json
    pit_id: str
    # How many records a run pushes: one per different ID.
    records: int
    # Those records in short: a run of others is refused.
    digest: str
    # The documents that match, those without the ID field included.
    documents: int
    repeated: int
    without_id: int
    # The first IDs, as text (a browser rounds a large number).
    samples: List[str]
    # How long the search can still be run.
    minutes: int
