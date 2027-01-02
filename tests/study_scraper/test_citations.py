from study_scraper.citations import (
    citation_candidates,
    extract_dois,
    extract_urls,
    references_section,
)


def test_extract_dois_normalizes_and_dedups():
    text = "See doi:10.1000/ABC.123, and https://doi.org/10.1000/abc.123. Also 10.5555/x-y)."
    assert extract_dois(text) == ["10.1000/abc.123", "10.5555/x-y"]


def test_extract_urls_skips_doi_resolver_and_trailing_punct():
    text = "Quelle: https://example.org/studie.pdf, https://doi.org/10.1/x und https://example.org/studie.pdf."
    assert extract_urls(text) == ["https://example.org/studie.pdf"]


def test_empty_inputs():
    assert extract_dois("") == []
    assert extract_urls(None) == []


def test_references_section_uses_last_heading():
    from study_scraper.citations import references_section
    text = "Inhalt\nLiteraturverzeichnis\n...\nKapitel 1 doi:10.1/body\n\n7. Literaturverzeichnis\nMüller (2020) 10.2/ref\n"
    sec = references_section(text)
    assert "10.2/ref" in sec and "10.1/body" not in sec


def test_references_section_absent():
    from study_scraper.citations import references_section
    assert references_section("kein Verzeichnis hier") == ""
    assert references_section(None) == ""


def test_mine_citations_only_reads_references_section():
    from study_scraper.citations import mine_citations
    text = "Body https://body.example/x doi:10.1001/body\nReferences\nA (2020) 10.1002/ref https://ref.example/s.pdf.\n"
    assert mine_citations(text) == {"dois": ["10.1002/ref"], "urls": ["https://ref.example/s.pdf"]}


def test_mine_citations_no_section():
    from study_scraper.citations import mine_citations
    assert mine_citations("doi:10.1001/x") == {"dois": [], "urls": []}


def test_citation_candidates_normalizes_and_dedupes():
    from study_scraper.citations import citation_candidates

    text = (
        "Body see https://ignored.example/x\n"
        "Literatur\n"
        "A. doi:10.1000/ABC.1. B. https://doi.org/10.1000/abc.1\n"
        "C. https://example.org/study.pdf, D. https://example.org/study.pdf\n"
    )
    assert citation_candidates(text) == [
        "https://doi.org/10.1000/abc.1",
        "https://example.org/study.pdf",
    ]


def test_citation_candidates_no_references_heading():
    from study_scraper.citations import citation_candidates

    assert citation_candidates("see 10.1000/x https://a.org") == []


def test_references_section_german_heading_variants():
    for heading in (
        "Referenzen",
        "Literaturangaben",
        "Quellen- und Literaturverzeichnis",
        "Quellen und Literaturverzeichnis",
        "Literatur und Quellen",
        "6. Quellenangaben:",
        "Literaturliste",
        "Quellenliste",
        "Literaturnachweis",
        "Literaturnachweise",
        "Quellennachweise",
        "Works Cited",
        "Zitierte Literatur",
        "Verwendete Literatur",
        "Verwendete Quellen",
        "References Cited",
        "Bibliografie",
        "Reference List",
        "Literature Cited",
        "Literature",
        "Sources",
        "Reference",
        "Weiterführende Literatur",
        "Weiterfuehrende Literatur",
        "Further Reading",
        "Weitere Literatur",
        "Weitere Quellen",
        "Weiterführende Quellen",
        "Weiterfuehrende Quellen",
        "Sources Cited",
        "Quellenhinweise",
        "Verwendete Literatur und Quellen",
        "Zitierte Quellen und Literatur",
        "Literaturempfehlungen",
        "Literaturübersicht",
        "Quellenübersicht",
        "Referenzliste",
        "Referenzverzeichnis",
        "Quellenangabe",
        "Literaturangabe",
        "Literaturhinweis",
        "Quellenhinweis",
    ):
        assert references_section(f"Text\n{heading}\nhttps://a.de/x") == "https://a.de/x"


def test_references_section_ignores_heading_inside_sentence():
    assert references_section("Siehe Referenzen im Anhang\nmehr") == ""


def test_citation_candidates_no_duplicate_for_www_doi_resolver():
    text = "Literatur\nhttps://www.doi.org/10.7777/q und https://a.de/x"
    assert citation_candidates(text) == ["https://doi.org/10.7777/q", "https://a.de/x"]
    assert extract_urls("https://www.doi.org/10.7777/q") == []


def test_trailing_exclamation_question_ellipsis_stripped():
    assert extract_dois("doi:10.1234/abc!") == ["10.1234/abc"]
    assert extract_urls("Siehe https://a.de/x? und https://b.de/y…") == [
        "https://a.de/x",
        "https://b.de/y",
    ]


def test_balanced_parentheses_kept_in_doi_and_url():
    text = "see 10.1016/S0140-6736(20)30183-5 and https://en.wikipedia.org/wiki/Foo_(bar)."
    assert extract_dois(text) == ["10.1016/s0140-6736(20)30183-5"]
    assert extract_urls(text) == ["https://en.wikipedia.org/wiki/Foo_(bar)"]


def test_enclosing_parenthesis_stripped():
    text = "(doi: 10.1000/abc123). (https://example.org/x)."
    assert extract_dois(text) == ["10.1000/abc123"]
    assert extract_urls(text) == ["https://example.org/x"]


def test_closing_typographic_quotes_and_braces_excluded():
    text = "„10.1234/abc“ «10.1234/def» 10.1234/ghi} ’10.1234/jkl’"
    assert extract_dois(text) == [
        "10.1234/abc", "10.1234/def", "10.1234/ghi", "10.1234/jkl"
    ]
    text = "„https://a.de/x“ «https://b.de/y» https://c.de/z}"
    assert extract_urls(text) == [
        "https://a.de/x", "https://b.de/y", "https://c.de/z"
    ]


def test_extract_urls_dedups_case_insensitive_scheme_and_host():
    text = "HTTPS://Example.ORG/Path/A und https://example.org/Path/A sowie https://example.org/path/a"
    assert extract_urls(text) == [
        "https://example.org/Path/A",
        "https://example.org/path/a",
    ]


def test_extract_urls_dedups_bare_host_trailing_slash():
    text = "https://example.org/ und https://Example.org sowie https://example.org/a/"
    assert extract_urls(text) == ["https://example.org", "https://example.org/a/"]


def test_invisible_chars_stripped_from_mined_dois_and_urls():
    text = "10.1000/xy­z and https://ex.org/a​b."
    assert extract_dois(text) == ["10.1000/xyz"]
    assert extract_urls(text) == ["https://ex.org/ab"]


def test_extract_dois_decodes_percent_encoded_slash():
    text = "See https://doi.org/10.1007%2Fs11205-020-02299-1 and 10.1000%2fabc."
    assert extract_dois(text) == ["10.1007/s11205-020-02299-1", "10.1000/abc"]


def test_extract_urls_picks_up_schemeless_www_links():
    text = "Siehe www.destatis.de/studie, https://www.destatis.de/studie und mail a@www.x.de."
    assert extract_urls(text) == [
        "https://www.destatis.de/studie",
    ]
    assert extract_urls("(www.bmas.de).") == ["https://www.bmas.de"]


def test_extract_urls_ignores_hostless_scheme_fragments():
    text = "wrapped https:// \nand http://, then https://,x but http://a.de/x ok"
    assert extract_urls(text) == ["http://a.de/x"]


def test_references_section_accepts_multilevel_numbered_headings():
    for heading in ("5.2 Literatur", "5.2.1. Quellenverzeichnis", "10.3 References"):
        assert references_section(f"Text\n{heading}\nhttps://a.de/x") == "https://a.de/x"


def test_references_section_accepts_roman_numeral_headings():
    for heading in ("VI. Literaturverzeichnis", "IV Quellen", "XII. References"):
        assert references_section(f"Text\n{heading}\nhttps://a.de/x") == "https://a.de/x"


def test_references_section_roman_prefix_needs_a_real_heading():
    assert references_section("Text\nVI. Literaturstudie zeigt\nhttps://a.de/x") == ""


def test_references_section_accepts_internetquellen_and_auswahl_suffix():
    for heading in ("Internetquellen", "Online-Quellen", "7 Literatur (Auswahl)",
                    "Literaturverzeichnis (Auszug):"):
        assert references_section(f"Text\n{heading}\nhttps://a.de/x") == "https://a.de/x"


def test_references_section_auswahl_needs_a_real_heading():
    assert references_section("Text\nLiteratur (Auswahl) zeigt\nhttps://a.de/x") == ""


def test_references_section_accepts_combined_angaben_headings():
    for heading in ("Quellen- und Literaturangaben", "Literatur- und Quellenangaben",
                    "8. Literatur und Quellennachweise", "Quellen und Literaturhinweise:"):
        assert references_section(f"Text\n{heading}\nhttps://a.de/x") == "https://a.de/x"


def test_references_section_accepts_combined_weiterfuehrende_headings():
    for heading in ("Quellen und weiterführende Literatur", "Literatur und weiterfuehrende Quellen:",
                    "9. Literatur und weiterführende Literatur"):
        assert references_section(f"Text\n{heading}\nhttps://a.de/x") == "https://a.de/x"


def test_references_section_weiterfuehrende_needs_a_real_heading():
    assert references_section("Text\nQuellen und weiterführende Literatur zeigen\nhttps://a.de/x") == ""


def test_references_section_accepts_combined_weitere_headings():
    for heading in ("Literatur und weitere Quellen", "Quellen und weitere Literatur:",
                    "10. Literatur und weitere Literatur"):
        assert references_section(f"Text\n{heading}\nhttps://a.de/x") == "https://a.de/x"


def test_references_section_weitere_needs_a_real_heading():
    assert references_section("Text\nQuellen und weitere Literatur zeigen\nhttps://a.de/x") == ""


def test_references_section_accepts_english_combined_headings():
    for heading in ("Sources and References", "References and Further Reading:",
                    "7. Literature and Sources"):
        assert references_section(f"Text\n{heading}\nhttps://a.de/x") == "https://a.de/x"


def test_references_section_english_combined_needs_a_real_heading():
    assert references_section("Text\nSources and references show\nhttps://a.de/x") == ""


def test_references_section_accepts_literatur_internetquellen_headings():
    for heading in ("Literatur und Internetquellen", "Internetquellen und Literatur",
                    "Literatur- und Internetquellen", "Internet- und Literaturquellen",
                    "Literaturquellen", "4. Online-Quellen und Literatur"):
        assert references_section(f"Text\n{heading}\nhttps://a.de/x") == "https://a.de/x"


def test_references_section_literatur_internet_needs_a_real_heading():
    assert references_section("Text\nLiteratur und Internetquellen zeigen\nhttps://a.de/x") == ""


def test_references_section_accepts_verzeichnis_angaben_combos():
    for heading in ("Quellenangaben und Literatur", "Literaturverzeichnis und Quellenverzeichnis",
                    "Quellenverzeichnis und Literatur:", "Literaturverzeichnis und Quellen",
                    "Quellen & Literatur", "5. Literatur & Quellen"):
        assert references_section(f"Text\n{heading}\nhttps://a.de/x") == "https://a.de/x"


def test_references_section_verzeichnis_combos_need_a_real_heading():
    assert references_section("Text\nQuellenangaben und Literatur zeigen\nhttps://a.de/x") == ""


def test_references_section_accepts_referenzen_and_links_combos():
    for heading in ("Referenzen und Literatur", "Referenzen und Quellen:", "Literatur und Links",
                    "Quellen und Links", "4. Quellen und Links"):
        assert references_section(f"Text\n{heading}\nhttps://a.de/x") == "https://a.de/x"


def test_references_section_links_combos_need_a_real_heading():
    assert references_section("Text\nQuellen und Links zeigen\nhttps://a.de/x") == ""


def test_references_section_accepts_anmerkungen_and_links_first_combos():
    for heading in ("Links und Literatur", "Literatur und Anmerkungen", "Quellen und Anmerkungen:",
                    "Anmerkungen und Literatur", "5. Anmerkungen und Quellen"):
        assert references_section(f"Text\n{heading}\nhttps://a.de/x") == "https://a.de/x"


def test_references_section_anmerkungen_combos_need_a_real_heading():
    assert references_section("Text\nAnmerkungen und Literatur zeigen\nhttps://a.de/x") == ""


def test_references_section_accepts_notes_and_footnote_combos():
    for heading in ("Notes and References", "Endnotes and Sources", "Fußnoten und Literatur",
                    "Fussnoten und Quellen", "Literatur und Endnoten:", "7. Notes and Literature"):
        assert references_section(f"Text\n{heading}\nhttps://a.de/x") == "https://a.de/x"


def test_references_section_notes_combos_need_a_real_heading():
    assert references_section("Text\nNotes and References are listed\nhttps://a.de/x") == ""


def test_references_section_accepts_standalone_footnote_headings():
    for heading in ("Fußnoten", "Fussnoten:", "Endnoten", "Footnotes", "Endnotes", "3. Fußnotenverzeichnis"):
        assert references_section(f"Text\n{heading}\nhttps://a.de/x") == "https://a.de/x"


def test_references_section_footnote_headings_need_a_real_heading():
    assert references_section("Text\nFootnotes are listed below\nhttps://a.de/x") == ""


def test_references_section_accepts_standalone_links_and_notes_headings():
    for heading in ("Weblinks", "Links:", "Anmerkungen", "Notes", "4. Weblink"):
        assert references_section(f"Text\n{heading}\nhttps://a.de/x") == "https://a.de/x"


def test_references_section_links_and_notes_need_a_real_heading():
    assert references_section("Text\nLinks are listed below\nhttps://a.de/x") == ""
    assert references_section("Text\nNotes on method\nhttps://a.de/x") == ""


def test_references_section_accepts_external_links_headings():
    for heading in ("Externe Links", "Weiterführende Links", "External links", "Web Links:", "Linkliste", "5. Linksammlung"):
        assert references_section(f"Text\n{heading}\nhttps://a.de/x") == "https://a.de/x"


def test_references_section_external_links_need_a_real_heading():
    assert references_section("Text\nExternal links are broken\nhttps://a.de/x") == ""


def test_references_section_accepts_selected_literature_headings():
    for heading in ("Ausgewählte Literatur", "Ausgewaehlte Quellen", "Selected references", "Selected Bibliography:", "Auswahlbibliographie", "4. Selected literature"):
        assert references_section(f"Text\n{heading}\nhttps://a.de/x") == "https://a.de/x"


def test_references_section_selected_literature_needs_a_real_heading():
    assert references_section("Text\nSelected references were reviewed\nhttps://a.de/x") == ""


def test_references_section_accepts_cited_works_and_list_headings():
    for heading in ("Cited literature", "Cited works", "Cited sources", "Referenced works", "Source list", "Sources list", "Literature list", "Reference list", "Suggested reading", "Recommended reading", "Benutzte Literatur", "Benutzte Quellen"):
        assert references_section(f"Text\n{heading}\nhttps://a.de/x") == "https://a.de/x", heading


def test_references_section_cited_works_need_a_real_heading():
    assert references_section("Text\nCited works were reviewed\nhttps://a.de/x") == ""


def test_references_section_accepts_reading_tip_headings():
    for heading in ("Lesetipps", "Lesetipp", "Leseempfehlungen", "Leseempfehlung:", "Lektürehinweise", "Lektüreempfehlungen", "Lektuerehinweise", "7. Lesetipps"):
        assert references_section(f"Text\n{heading}\nhttps://a.de/x") == "https://a.de/x", heading


def test_references_section_reading_tips_need_a_real_heading():
    assert references_section("Text\nLesetipps für Eltern sind hier\nhttps://a.de/x") == ""


def test_references_section_accepts_additional_reading_headings():
    for heading in ("Additional reading", "Additional sources", "Additional references", "Additional literature", "Further sources", "Further references", "Further literature:", "5. Additional Reading"):
        assert references_section(f"Text\n{heading}\nhttps://a.de/x") == "https://a.de/x", heading


def test_references_section_additional_reading_needs_a_real_heading():
    assert references_section("Text\nFurther sources of income are listed\nhttps://a.de/x") == ""
