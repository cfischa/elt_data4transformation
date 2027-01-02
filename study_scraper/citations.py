"""Extract candidate DOIs / URLs from study full text (citation mining, step 1).

Pure functions only: no I/O, no DB. Wiring into the pipeline is a later step.
"""
from __future__ import annotations

import re
from typing import List

_DOI_RE = re.compile(r"\b(10\.\d{4,9}/[^\s<>\"'\]}“”„‘’«»]+)", re.IGNORECASE)
_URL_RE = re.compile(r"(?:https?://(?=\w)|(?<![\w./@-])www\.)[^\s<>\"'\]}“”„‘’«»]+", re.IGNORECASE)
_TRAIL = ".,;:!?…"
# Soft hyphens / zero-width chars are invisible PDF-extraction artefacts.
_INVISIBLE_RE = re.compile("[\u00ad\u200b\u200c\u200d\u2060\ufeff]")
# ``10.1007%2Fs123`` (DOI inside a percent-encoded link) -> ``10.1007/s123``.
_ENCODED_SLASH_RE = re.compile(r"\b(10\.\d{4,9})%2F", re.IGNORECASE)


def _prep(text: str) -> str:
    """Drop invisible chars and decode the slash after a DOI prefix."""
    return _ENCODED_SLASH_RE.sub(r"\1/", _INVISIBLE_RE.sub("", text or ""))


def _clean(token: str) -> str:
    """Strip trailing punctuation and unbalanced closing parentheses.

    Balanced parentheses stay (``10.1016/S0140-6736(20)30183-5``); a ``)``
    closing an enclosing "(doi: ...)" is dropped.
    """
    token = token.rstrip(_TRAIL)
    while token.endswith(")") and token.count(")") > token.count("("):
        token = token[:-1].rstrip(_TRAIL)
    return token


def _normalize_origin(url: str) -> str:
    """Lower-case scheme and host (case-insensitive); the path is left as is.

    A bare-host URL with a lone trailing ``/`` equals the one without it.
    """
    m = re.match(r"(https?://)([^/?#]*)", url, re.IGNORECASE)
    if not m:
        return url
    rest = url[m.end():]
    if rest == "/":
        rest = ""
    return m.group(1).lower() + m.group(2).lower() + rest


def extract_dois(text: str) -> List[str]:
    """Return unique lower-cased DOIs in order of first appearance."""
    seen: dict = {}
    for m in _DOI_RE.finditer(_prep(text)):
        doi = _clean(m.group(1)).lower()
        if doi:
            seen.setdefault(doi, None)
    return list(seen)


def extract_urls(text: str) -> List[str]:
    """Return unique non-DOI-resolver http(s) URLs in order of appearance."""
    seen: dict = {}
    for m in _URL_RE.finditer(_INVISIBLE_RE.sub("", text or "")):
        url = _clean(m.group(0))
        if url.lower().startswith("www."):
            if "." not in url[4:]:
                continue  # "www." + no domain: not a URL
            url = "https://" + url  # scheme-less link, common in PDF refs
        if re.match(r"https?://(?:dx\.|www\.)?doi\.org/", url, re.IGNORECASE):
            continue  # already covered by extract_dois
        seen.setdefault(_normalize_origin(url), None)
    return list(seen)


_REF_HEADING_RE = re.compile(
    r"^\s*(?:(?:\d+(?:\.\d+)*|[IVX]+)\.?\s*)?(?:"
    r"quellen-?\s+und\s+literatur(?:verzeichnis|angaben?|hinweise?|nachweise?)?|"
    r"literatur-?\s+und\s+quellen(?:verzeichnis|angaben?|hinweise?|nachweise?)?|"
    r"literatur(?:verzeichnis|angaben?|hinweise?|liste|nachweise?|empfehlung(?:en)?|(?:ü|ue)bersicht)?|"
    r"quellen(?:verzeichnis|angaben?|liste|nachweise?|hinweise?|(?:ü|ue)bersicht)?|"
    r"(?:internet|online)-?\s*quellen(?:verzeichnis)?|"
    r"(?:zitierte|verwendete)\s+(?:literatur|quellen)(?:\s+und\s+(?:literatur|quellen))?|"
    r"(?:(?:literatur|quellen)\s+und\s+)?weiterf(?:ü|ue)hrende\s+(?:literatur|quellen)|(?:(?:literatur|quellen)\s+und\s+)?weitere\s+(?:literatur|quellen)|further\s+reading|"
    r"(?:literatur|quellen)(?:verzeichnis|angaben)\s*(?:und|&)\s*(?:literatur|quellen)(?:verzeichnis|angaben)?|(?:literatur|quellen)\s*&\s*(?:literatur|quellen)|"
    r"literaturquellen|(?:literatur|internet|online)-?\s*(?:und|&)\s*(?:literatur(?:quellen)?|(?:internet|online)-?\s*quellen)|(?:internet|online)-?\s*quellen\s+und\s+literatur|"
    r"(?:references|sources|literature|bibliography)\s+and\s+(?:references|sources|literature|further\s+reading)|"
    r"referenzen\s+und\s+(?:literatur|quellen)|(?:literatur|quellen)\s+und\s+links|"
    r"links\s+und\s+(?:literatur|quellen)|(?:literatur|quellen)\s+und\s+anmerkungen|anmerkungen\s+und\s+(?:literatur|quellen)|"
    r"(?:notes|endnotes)\s+and\s+(?:references|sources|literature)|(?:fu(?:ß|ss)noten|endnoten)\s+und\s+(?:literatur|quellen)|(?:literatur|quellen)\s+und\s+(?:fu(?:ß|ss)noten|endnoten)|"
    r"(?:fu(?:ß|ss)|end)noten(?:verzeichnis|apparat)?|(?:foot|end)notes|"
    r"weblinks?|links|anmerkungen|notes|"
    r"(?:(?:externe|weiterf(?:ü|ue)hrende)\s+links?|(?:web|external)\s+links?|link(?:liste|sammlung))|"
    r"(?:ausgew(?:ä|ae)hlte|selected)\s+(?:literatur|quellen|references|literature|sources|bibliography|bibliografie)|auswahlbibliograph?ie|"
    r"(?:cited|referenced)\s+(?:literature|works|sources|references)|(?:source|literature|reference)s?\s+list|(?:suggested|recommended)\s+(?:reading|literature)|benutzte\s+(?:literatur|quellen)|"
    r"(?:additional\s+(?:reading|sources|references|literature)|further\s+(?:sources|references|literature))|"
    r"lesetipps?|leseempfehlung(?:en)?|lekt(?:ü|ue)re(?:hinweise|empfehlung(?:en)?|tipps?)|"
    r"referenz(?:en|liste|verzeichnis)|references?(?:\s+(?:list|cited))?|works\s+cited|literature(?:\s+cited)?|sources(?:\s+cited)?|biblio(?:graph(?:y|ie)|grafie)"
    r")(?:\s*\((?:auswahl|auszug)\))?\s*:?\s*$",
    re.IGNORECASE | re.MULTILINE,
)


def references_section(text: str) -> str:
    """Return the text after the last references-style heading, else ''.

    Headings recognised (own line): Literatur(verzeichnis), Quellen(verzeichnis), Literature (cited), Sources,
    References, Bibliography. Using the last match skips table-of-contents hits.
    """
    matches = list(_REF_HEADING_RE.finditer(text or ""))
    if not matches:
        return ""
    return text[matches[-1].end():].strip()


def mine_citations(text: str) -> dict:
    """Return {'dois': [...], 'urls': [...]} found in the references section.

    Only the references section is searched, so body-text links are ignored.
    Both lists are empty when no references heading is found.
    """
    section = references_section(text)
    return {"dois": extract_dois(section), "urls": extract_urls(section)}


def citation_candidates(text: str) -> List[str]:
    """Return unique candidate URLs mined from the references section.

    DOIs are normalized to ``https://doi.org/<doi>`` and listed first, followed
    by plain URLs, each in order of first appearance.
    """
    mined = mine_citations(text)
    urls = [f"https://doi.org/{d}" for d in mined["dois"]] + mined["urls"]
    return list(dict.fromkeys(urls))
