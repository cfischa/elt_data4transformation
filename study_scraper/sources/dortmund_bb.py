"""Dortmund Buerger*innenbefragung lake source (issue #260).

opendata.ruhr is a CKAN portal that republishes the city of Dortmund's annual
citizen survey on the impact-oriented budget (Buerger*innenbefragung zum
wirkungsorientierten Haushalt, 2013-2020). Like `leipzig_kbu`, this reuses the
GovData CKAN code and lands the dataset/resource *listing* as study records;
resources are linked in the preserved payload, never downloaded.

Gates: the CKAN `license_id` must be on an open-licence allowlist, and the
dataset must belong to the `dortmund` organisation (the free-text query could
otherwise match other portal publishers). Anything else is skipped.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Any, Dict, Optional

from study_scraper.models import SourceRecord
from study_scraper.sources.govdata import GovDataSource


LOGGER = logging.getLogger(__name__)

DORTMUND_BASE_URL = "https://opendata.ruhr/api/3/action/package_search"
DEFAULT_QUERY = "Bürger*innenbefragung Wirkungsorientierten Haushalt"
ORGANIZATION = "dortmund"

# opendata.ruhr spells DL-DE Zero 2.0 as "dl-zero-de/2.0".
ALLOWED_LICENSE_IDS = frozenset(
    {
        "dl-zero-de/2.0",
        "dl-de-zero-2.0",
        "dl-by-de/2.0",
        "dl-de-by-2.0",
        "cc-zero",
        "cc-by",
        "cc-by-sa",
    }
)


class DortmundBBSource(GovDataSource):
    """Lake source for Dortmund's Buerger*innenbefragung datasets on opendata.ruhr."""

    source_id = "dortmund_bb"
    dataset_url_base = "https://opendata.ruhr/dataset/"
    fetch_source = "opendata_ruhr_ckan_package_search"

    def __init__(self, **kwargs: Any) -> None:
        kwargs.setdefault("base_url", DORTMUND_BASE_URL)
        if not kwargs.get("queries") and kwargs.get("from_file") is None:
            kwargs["queries"] = [DEFAULT_QUERY]
        super().__init__(**kwargs)

    def _build_record(
        self,
        *,
        dataset: Dict[str, Any],
        now: datetime,
        run_id: str,
        query: Optional[str] = None,
    ) -> Optional[SourceRecord]:
        label = dataset.get("name") or dataset.get("id")
        org = (dataset.get("organization") or {}).get("name")
        if org != ORGANIZATION:
            LOGGER.warning("dortmund_bb skipping %r: organisation %r", label, org)
            return None
        license_id = str(dataset.get("license_id") or "").strip().lower()
        if license_id not in ALLOWED_LICENSE_IDS:
            LOGGER.warning(
                "dortmund_bb skipping %r: licence %r not on allowlist",
                label,
                license_id or None,
            )
            return None
        return super()._build_record(
            dataset=dataset, now=now, run_id=run_id, query=query
        )
