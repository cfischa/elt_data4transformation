"""Tests for the Dortmund Buerger*innenbefragung CKAN lake source (#260)."""

from __future__ import annotations

from pathlib import Path

from study_scraper.sources.dortmund_bb import DortmundBBSource

FIXTURE = (
    Path(__file__).resolve().parent / "fixtures" / "dortmund_bb" / "sample.json"
)
RUN = "00000000-0000-0000-0000-000000000000"


def _records():
    with DortmundBBSource(from_file=FIXTURE) as src:
        return list(src.iter_records(run_id=RUN))


def test_foreign_org_and_closed_licence_skipped() -> None:
    names = {r.canonical_url.rsplit("/", 1)[-1] for r in _records()}
    assert names == {
        "burgerinnenbefragung-zum-wirkungsorientierten-haushalt-raumlich1",
        "burgerinnenbefragung-zum-wirkungsorientierten-haushalt-demographisch1",
    }


def test_record_carries_identity_licence_and_provenance() -> None:
    rec = next(r for r in _records() if r.canonical_url.endswith("raumlich1"))
    assert rec.source_id == "dortmund_bb"
    assert rec.canonical_url.startswith("https://opendata.ruhr/dataset/")
    assert rec.license == "Datenlizenz Deutschland – Zero – Version 2.0"
    assert rec.provenance["fetch_source"] == "opendata_ruhr_ckan_package_search"
    assert rec.payload["resources"][0]["format"] == "CSV"


def test_live_defaults_point_at_opendata_ruhr() -> None:
    src = DortmundBBSource()
    try:
        assert "opendata.ruhr" in src._base_url
        assert src._queries
    finally:
        src.close()
