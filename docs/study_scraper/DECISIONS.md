# Decisions

This document tracks design decisions for the study scraper. Two sections:

- **Accepted** — decided, with rationale. Change requires a new entry that
  supersedes the previous one.
- **Open** — questions that block work. Each has a concrete proposal so the
  maintainer can reply with "yes" / "no, do X instead" / specifics.

---

## Accepted

### A1. Pivot from fixed-source ELT to study scraper
- **Date:** 2026-04-30
- **Decision:** Deprioritize the Airflow / ClickHouse / dbt / Streamlit ELT
  platform. Build a study scraper as the new core, driven by a topics sheet.
- **Rationale:** The repo's own `docs/PRD.md` already pointed at scraping the
  internet for representative polls; the build drifted into ELT plumbing.
  See `STATUS.md`.
- **Consequence:** Legacy code under `connectors/`, `dags/`, `dbt_project/`,
  `streamlit_app/` is not deleted but is **frozen**. New work goes into
  `study_scraper/` (proposed top-level package).

### A2. Independent project, minimal dependencies on legacy code
- **Date:** 2026-04-30
- **Decision:** The scraper must run without Airflow, ClickHouse, dbt, or
  Streamlit. Allowed cross-imports from legacy code: `config/topics/`
  (taxonomy YAML), and (with a thin abstraction) the matching rules from
  `pipeline/topic_classifier.py`.
- **Rationale:** Maintainer asked for "a truly independent coding project".
  Carrying the heavy stack would defeat the simplification.

### A3. Scrapy scaffold is broken — do not extend it
- **Date:** 2026-04-30
- **Decision:** `scraping/` will not be the home of new code. New scraping
  code lives under `study_scraper/`. We may either delete `scraping/` later
  or leave it frozen alongside the legacy ELT.
- **Rationale:** `scraping/settings.py` and `spiders/example_spider.py`
  reference modules (`pipelines`, `middlewares`, `items`, `utils`) that do
  not exist on disk. Fixing this in place buys nothing for the new project.

### A4. Topics sheet format = CSV (resolves Q1)
- **Date:** 2026-05-05
- **Decision:** Maintainer-edited topics live in
  `config/topics/topics.csv` with columns:
  `id, name, description, language, include_keywords, exclude_keywords,
  synonyms`. List-valued columns use `|` as separator (CSV-friendly,
  unambiguous). The existing `taxonomy.yml` is treated as a derived/legacy
  view; the scraper reads CSV directly.
- **Rationale:** Maintainer chose CSV in Q1.
- **Consequence:** Need a CSV loader (`study_scraper/topics.py`) and a
  bootstrap CSV seeded from the four topics in `taxonomy.yml`.

### A5. "Study" definition is inclusive (resolves Q3)
- **Date:** 2026-05-05
- **Decision:** A "study" is any artifact (HTML page or PDF) that is about
  at least one configured topic. Pure-qualitative policy papers without
  numbers are **in**. We capture them with a flag
  `has_quantitative_data: bool` (best-effort detection during extraction)
  so step 2 can filter if needed.
- **Rationale:** Maintainer chose "in" in Q3. Keeping a quantitative flag
  keeps the door open for step-2 filtering without losing recall now.

### A6. Tier-1 discovery sources = SSOAR, OpenAlex, DAWUM, Bundestag (resolves Q4)
- **Date:** 2026-05-05
- **Decision:** Build, in order: GESIS SSOAR → OpenAlex → DAWUM (reused as
  a source, not as the whole pipeline) → Bundestag publications. Tier 2
  (think tanks, polling release pages, BASE/CORE) is deferred until the
  eval harness exists.
- **Rationale:** Maintainer confirmed Q4.

### A7. Storage stack = Supabase, with a local-dev fallback (resolves Q5)
- **Date:** 2026-05-05
- **Decision:** Primary store is **Supabase** (Postgres for structured
  data, Supabase Storage for raw PDFs/HTML artifacts). Connection via
  `SUPABASE_URL` and `SUPABASE_SERVICE_KEY` env vars. ClickHouse remains
  available as a documented secondary sink **only if** Supabase is not
  reachable for a given deployment — but is not the default.
- **Local-dev fallback:** Code targets a clean SQL interface (asyncpg /
  psycopg) so a local Postgres (Docker container or `supabase start`) is
  drop-in equivalent. SQLite is **not** a fallback — Supabase-specific
  features (RLS, JSONB, full-text search) push us toward Postgres
  consistently.
- **Schema:** SQL migrations live under `study_scraper/migrations/` and
  are also valid Supabase migrations.
- **Rationale:** Maintainer chose Supabase in Q5. ClickHouse stays as the
  documented escape hatch per the wording "otherwise stay with
  ClickHouse".
- **Open sub-question:** Maintainer needs to provision a Supabase project
  and share `SUPABASE_URL` + service key (or set up a local
  `supabase start` instance) before live ingestion. See follow-up Q11.

### A8. Orchestration = CLI + cron (resolves Q6)
- **Date:** 2026-05-05
- **Decision:** No Airflow. The scraper is a Typer-based CLI exposed as
  `python -m study_scraper ...`. Periodic runs via cron locally or a
  GitHub Action when the project graduates to scheduled cloud runs.
- **Rationale:** Maintainer confirmed Q6.

### A9. Two-stage topic relevance: rules + local embeddings (resolves Q7)
- **Date:** 2026-05-05
- **Decision:** Stage 1 = rule-based matcher ported from
  `pipeline/topic_classifier.py` (cheap; runs over candidate titles +
  abstracts during discovery). Stage 2 = sentence-embedding similarity
  (multilingual model running locally; default
  `paraphrase-multilingual-MiniLM-L12-v2` or similar — exact pick recorded
  when integrated) over the abstract / first-page text. Both scores are
  stored on the `Study` row; final decision uses a tunable threshold per
  topic.
- **Rationale:** Maintainer accepted Q7. Local-only inference avoids API
  cost and external-call dependency.

### A21. LLM attribution extractor (Option A): structured (question, position, %) triples
- **Date:** 2026-06-15
- **Decision:** Add `llm-v1`, an Anthropic-API extractor that turns a
  study's text + regex claims into structured
  `(question, position, percentage)` attributions — the answer shape an
  issue-polling system needs. Maintainer chose **Option A** (a thin
  API-calling module) over Option B (a Cowork agent doing the
  reasoning).
- **Cost note (honest):** Option A meters tokens against the operator's
  `ANTHROPIC_API_KEY`. To honour the maintainer's "no extra API cost
  for now" intent, the same module also ships an **offline path**
  (`attribute-prompts` → answer in a Cowork session → `attribute-apply`)
  that runs the identical pure parser with zero API spend. Live and
  offline produce identical rows. Model defaults to `claude-opus-4-8`
  (skill default); `STUDY_SCRAPER_LLM_MODEL` overrides it for cheap bulk
  runs (e.g. `claude-haiku-4-5`) — the operator's cost call, not ours.
- **Implementation:** `study_scraper/extractors/llm_v1.py` (pure prompt
  build / response parse / JSON schema + lazy-SDK `extract_live`),
  `study_scraper/attribute.py` (orchestrator: live, dump-prompts,
  apply-responses), migration 0008 (`attributions` table +
  `attribution_queue` view), storage helpers, CLI `attribute` /
  `attribute-prompts` / `attribute-apply` / `ask`.
- **Design conformance (claude-api skill):** prompt caching on the
  frozen system prompt (per-study text is volatile, sent after the
  cached prefix); `output_config.format` structured output; lazy
  `import anthropic` so tests + offline path need neither SDK nor key.
- **Where it sits in the pipeline:** regex-v1 (abstract) and regex-v2
  (full text) find numbers; llm-v1 attributes them. Queue =
  `attribution_queue` (kept studies with claims, no attribution yet).
- **Still future:** dual-target attribution on `source_record`s (table
  supports it; orchestrator currently targets studies); confidence-
  weighted dedup of the same finding across studies.

### A20. Full-document statistics extraction unblocked (supersedes A13's deferral)
- **Date:** 2026-06-11
- **Decision:** Full-document scanning is now IN scope and built.
  Maintainer: "lots of relevant data scraped … does not mean to read
  just abstracts, rather than scanning a lot of documents, or even
  better, have all the statistics and quantitative connections for
  all the studies which are relevant. We could also think about
  having quantitative statistics plus studies we need to read."
- **What changed vs A13:** A13 deferred PDF extraction in favour of
  structured sources first. The structured-source tier-1 is now built
  (DAWUM, GESIS, Eurostat + SSOAR/OpenAlex catalog), so the deferral
  has served its purpose; A20 lifts it.
- **The hybrid model, as built:**
  1. **Quantitative track** — `study_scraper fulltext` fetches each
     kept study's document (PDF or HTML), extracts the FULL text, and
     runs the claim extractor over the whole body
     (`extractor='regex-v2'`, `source_field='fulltext'`). Coexists
     with abstract claims (`regex-v1`); each extractor's re-run
     replaces only its own rows.
  2. **Reading track** — kept studies with zero claims surface on the
     `reading_list` view (migration 0007) with a reason:
     `no_artifact` (fetch pending) or `no_claims` (fetched, but
     nothing quantitative — a human reads it).
- **Raw artifacts** are stored on disk under
  `settings.artifact_local_dir/<study_id>.<pdf|html>` and referenced
  via `studies.raw_artifact_ref` (provenance, re-extraction).
- **Still future:** LLM-based claim extractor (`llm-v1`) to
  disambiguate WHAT each percentage refers to; landing-page → PDF
  link resolution (waits for live hit-rate data; RUNBOOK §3); A17's
  crawl4ai stance is unchanged (re-evaluate with the T3 tier).

### A19. Eurostat lake source (additive)
- **Date:** 2026-05-31
- **Decision:** Add Eurostat as a lake source via the public
  dissemination API at
  `https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/{code}`.
  No auth. Operator picks dataset codes per ingest run
  (`ingest --source eurostat --code env_air_gge --code nrg_bal_s`).
- **Rationale:** Per the A13 / A14 priority on structured-data
  sources, Eurostat is the lowest-friction T1 source after DAWUM and
  GESIS. JSON-stat 2.0 payloads preserve cleanly into `source_records`;
  per-table typed views (e.g. `eurostat_ghg`) can land later when an
  access pattern needs them.
- **Implementation:** `study_scraper/sources/eurostat.py`. Two modes
  (live + from_file), like DAWUM/GESIS. License recorded per record
  (CC BY 4.0). Fixture has real codes (`env_air_gge`, `nrg_bal_s`)
  in the JSON-stat 2.0 shape.

### A14.1 / A19.1. Eurostat fetch filters to geo=DE + size guard
- **Date:** 2026-06-24
- **Trigger:** First live run crashed with `MemoryError` on `nrg_bal_s`
  (Simplified energy balances): unfiltered it is ~69 MB / 1.6M data
  points, and `json.loads` exploded it into hundreds of MB of Python
  objects.
- **Decision:** The live Eurostat fetch now (a) applies `geo=DE` by
  default — this is a German scraper, so Germany is the relevant slice
  and it shrinks payloads ~30x; (b) guards every response with
  `max_bytes` (25 MB default) and *skips with a warning* rather than
  crashing; (c) on HTTP 400 to the filtered request (dataset has no
  `geo` dimension) retries once unfiltered, still under the guard.
  CLI: `--geo DE` (default), `--geo FR`, or `--geo ""` for all
  countries. The applied filter is recorded in `provenance.filters`.
- **Rationale:** Coverage-first must stay resilient — one pathological
  table can't be allowed to abort an otherwise-good run, and the
  default should fetch relevant, tractable data without operator
  tuning.
- **Tests:** `tests/study_scraper/test_eurostat_fetch.py` (DB-free,
  httpx MockTransport): default geo, custom geo, opt-out, size-skip,
  400→unfiltered retry, payload round-trip.

### A18. Phase 5d step 1 — capture OpenAlex citation graph in provenance
- **Date:** 2026-05-31
- **Decision:** When the OpenAlex source ingests a Work, capture its
  `referenced_works[]` and `related_works[]` arrays in two places:
  (a) `Candidate.raw` for downstream debugging; (b) `Study.provenance`
  (allowed-extras dict) so the IDs are queryable via SQL
  (`provenance->'referenced_works'`). Cap at 200 IDs per side to avoid
  bloating rows on long bibliographies.
- **Rationale:** Foundation for the Phase 5d reference-follower. The
  active fetcher (which materializes referenced IDs as new candidates)
  lands later; this commit makes the data available so the follower
  has somewhere to start.
- **No new schema:** uses the existing `provenance jsonb` column; no
  migration needed.

### A17. crawl4ai NOT adopted for the next iteration (evaluated 2026-05-31)
- **Date:** 2026-05-31
- **Decision:** Do not pull in
  [crawl4ai](https://github.com/unclecode/crawl4ai) for the next
  iteration. Re-evaluate when the A13 T3-tier (think-tank pages,
  polling-firm press releases) is unblocked.
- **Rationale:** crawl4ai is a real, mature tool (Python + Playwright
  + async; clean Markdown / JSON / PDF output; LLM-driven extraction
  optional). But:
  1. **Wrong tier:** our T1 sources (DAWUM, GESIS SPARQL, Destatis,
     Eurostat) all have structured APIs we already hit directly. No
     HTML rendering needed. crawl4ai would not improve them.
  2. **A13 deferred unstructured/PDF work** — adopting crawl4ai now
     would invite scope creep on the deferred tier.
  3. **A14 lake principle conflicts with LLM-pre-processed payloads**
     — we want raw payloads stored, not pre-summarised Markdown.
     crawl4ai's "clean Markdown" output filters content; the lake
     principle says preserve as-is, transform later via views.
  4. **Playwright weight:** Chromium runtime dependency adds 200+MB
     and complicates the operator environment.
- **When to reconsider:** when we wire the T3 tier (think-tank
  sitemaps, polling-firm press releases). crawl4ai then becomes a
  candidate alongside plain BeautifulSoup; pick by per-source need.

### A16. Title-near-duplicate dedup via pg_trgm (closes Phase 5b)
- **Date:** 2026-05-31
- **Decision:** When DOI dedup misses, fall back to a pg_trgm
  similarity lookup over `lower(title)`. Threshold 0.85, scoped to
  the same `publication_year` (or NULL on either side).
- **Rationale:** Many press-release-style records carry no DOI; the
  Erdgas-für-den-Klimaschutz study had been appearing twice in the
  catalog (once via SSOAR's handle URL, once via OpenAlex's openalex
  id). Title-near-dup collapses these without changing the data model.
- **Concrete shape (migration 0006):**
  - `CREATE EXTENSION pg_trgm WITH SCHEMA public` (explicit schema so
    `public.similarity` / `OPERATOR(public.%)` resolve regardless of
    session search_path).
  - GIN trigram index on `lower(title)`.
  - SQL function `find_title_dup(candidate_id, candidate_title,
    candidate_year, min_similarity=0.85)` returning the existing
    study to merge into, if any.
  - `upsert_study()` calls it as the fallback after DOI dedup.
- **Consequences:**
  - DOI dedup runs first; title dedup is the fallback. Both merge
    into the existing row; the new URL accumulates in `source_urls`
    and the new topic into `topic_ids`.
  - When the existing row has no DOI and the new candidate brings
    one, the DOI gets promoted into the existing row via COALESCE.
  - First-recorded `title` / `publisher` / `publication_date` /
    `abstract` stay frozen on dedup (lake principle).
  - Tests `test_dedup.py` cover identical-title, near-identical-
    title, different-titles, different-publication-year (no merge),
    DOI-before-title precedence, and DOI promotion on dedup.

### A15. GESIS Knowledge Graph SPARQL source — no auth (resolves Q17 catalog half)
- **Date:** 2026-05-31
- **Decision:** Ingest GESIS catalog metadata via the public SPARQL
  endpoint at `data.gesis.org/gesiskg/sparql`. **No authentication.**
  The legacy connector's `GESIS_API_KEY` env var was declared but
  never read; removed from `.env.example` and `docker-compose.yml`.
- **Rationale:** Q17 investigation 2026-05-29: the GESIS Knowledge
  Graph is public; the legacy `GESIS_API_KEY` slot was leftover from
  a different design intent. Same applies to `SOEP_API_KEY` (also
  unused; SOEP microdata uses account login, not an API key).
- **Implementation:** `study_scraper/sources/gesis.py` (lake source;
  emits `SourceRecord` per `schema:Dataset` URI; payload preserves
  the SPARQL SELECT result triples sorted for stable hashing). DOI is
  surfaced as a typed column when present in the triples.
- **Q17 microdata half (`search.gesis.org` post-login flow for
  SPSS/Stata/CSV bytes)** remains open as Q19 — deferred until we
  need bytes, not metadata.

### A14. Lake-style storage for structured-data sources (resolves Q16-v2)
- **Date:** 2026-05-29
- **Decision:** Structured-data sources land in **one universal
  `source_records` table** (not one table per source). Payload is
  captured as-is (`payload jsonb` for JSON/CSV/small structured,
  `payload_uri` for binary). Per-source typed access is provided via
  **SQL views over `source_records`**, added when an access pattern
  needs them — not pre-built per source.
- **Rationale:** Maintainer Q16-v2: "Collect the data as they are
  first. We can later think about how to process them." Pattern A
  (table per source) locks code to per-source schemas and forces a
  migration on every upstream change. Lake-then-view delays
  structural decisions until they pay off.
- **Concrete shape (migration 0005):**
  - `source_records (id, source_id, source_record_id, canonical_url,
     format, content_type, content_hash, payload jsonb, payload_uri,
     topic_ids, doi, license, fetched_at, discovery_run_id, status,
     reviewed_*, provenance jsonb, created_at, updated_at)`.
  - `id = sha256(source_id || '|' || canonical_url)` — idempotent
    across re-fetches, different across sources for the same URL.
  - CHECK constraint: exactly one of `payload` / `payload_uri` set.
  - Q12 review queue applies here too (`status` column).
- **`claims` table extended** with optional `source_record_id` FK and
  a CHECK that exactly one of `study_id` / `source_record_id` is set.
  Phase 6 claim extraction will write against either kind of target.
- **First view shipped (proof of pattern):** `dawum_polls` and
  `dawum_poll_results` over the DAWUM lake rows. Maintainer can run
  `SELECT party_shortcut, AVG(percentage) FROM
  study_scraper.dawum_poll_results GROUP BY party_shortcut` directly.
- **Q18 (file-only vs row-level) goes away** under this decision:
  everything is payload-stored; row-level access is a view, not an
  ingest-time choice. Q17 (GESIS auth) still open.
- **Supersedes:** Q16 (original "dedicated `datasets` table" proposal).

### A13. Structured data first; PDF full-text extraction deferred
- **Date:** 2026-05-28
- **Decision:** Prioritise sources that deliver **structured data**
  (databases, JSON / CSV / RDF / XLSX downloads, statistical-office APIs)
  over sources that publish unstructured prose (think-tank PDFs, news
  HTML). Phase 6-full (PDF text + claim re-extraction) is **future
  work**, not the next phase.
- **Rationale:** Maintainer 2026-05-28: "We should not focus on pdf
  study extraction first. Future task. We want to focus on database
  data / structured data like files and db." The 2026-05-28 example-
  question measurement showed the *mechanism* works (regex over
  abstracts produced 62 % / 55 % answers); what's missing is *volume*.
  Volume from structured sources comes cheaper, with better provenance,
  and without PDF-extraction quality risk.
- **Consequences:**
  1. **Sources expansion (Phase 5c) reorders** — structured sources
     first: DAWUM (JSON polling API), GESIS DBK (datasets + codebooks),
     Destatis GENESIS (statistical tables), Eurostat (statistical
     tables), BAMF migration data, UBA Klimabilanz / Umweltbundesamt
     structured downloads. Think-tank SitemapSource (HTML / PDF) drops
     in priority.
  2. **Polling-press-release source** is *not* what we build next —
     those publish HTML/PDF. The same questions are answerable from
     DAWUM (party polling) and from issue-poll datasets where they
     exist as structured files.
  3. **PDF fetching, OCR, full-text claim extraction** stay on the
     roadmap but explicitly **future work** — not before the
     structured sources land.
  4. **Schema impact** — a `datasets` notion is needed alongside
     `studies`. A study points at a publication; a dataset points at
     queryable rows. Q16 (new open question) below.

### A12. Coverage is the primary metric (paradigm sharpened)
- **Date:** 2026-05-28
- **Decision:** Coverage — the breadth of studies we have ingested
  across the universe of German-political-topic publications — is the
  **primary** project metric. Precision, extraction quality, and the
  other dimensions in `GOAL.md` are secondary and serve coverage being
  useful. When designs conflict, the choice that produces broader
  coverage wins by default.
- **Rationale:** Maintainer (2026-05-28): "Heart of the project is a
  high coverage of all studies for German politic topics." The
  original `GOAL.md` listed coverage as one of six dimensions; that
  framing implied equal weighting and led to a precision-leaning
  default at ingest time. The new framing matches the project's
  intent.
- **Consequences (changes to current code / docs):**
  1. `GOAL.md` rewritten: coverage promoted to primary; precision /
     extraction-quality reclassified as secondary. Studies containing
     extractable survey/poll data remain a **selection emphasis**
     (priority signal via `has_quantitative_data`, not a hard filter)
     — restored per maintainer 2026-05-28. Qualitative studies stay
     in scope per A5.
  2. Old success criteria (precision ≥ 90 %, fields ≥ 95 %) lowered to
     secondary thresholds. New primary criteria added: source count,
     studies-per-topic count, new-source discovery.
  3. The default ingest `min_score` stays a tunable knob, but the
     **default direction is recall over precision**. Precision is
     dock-managed (the topics editor's preview panel lets the operator
     fix false positives by editing keywords, not by raising the
     threshold).
  4. **No source dropped speculatively.** My earlier reasoning of
     "pull DAWUM only if a coverage gap shows up" is overturned by
     this decision — more sources = more coverage, period, unless a
     source is genuinely off-topic or paywalled.
  5. New work category: **new-source discovery** — tooling that finds
     candidate sources we haven't wired up yet. Becomes Phase 5d.

### A11. Streamlit allowed for the control UI only (scoped exception to A2)
- **Date:** 2026-05-28
- **Decision:** Streamlit is permitted **inside `study_scraper/console/`**
  and nowhere else. The ingest pipeline (`study_scraper/discovery/`,
  `pipeline.py`, `storage/`, CLI) must not import `streamlit` —
  enforced by code review, not by tooling.
- **Rationale:** A2 says the project must run without Streamlit. The
  control UI is a separate concern (read-only DB views + a CSV editor)
  with no path into the ingest pipeline; keeping it inside the same
  package is convenient and keeps it from drifting away from the data
  model. The cost of a tiny streamlit dependency for the operator UI
  is small; the cost of building a separate package for two pages is
  large.
- **Scope of the UI:** strictly two features for v1, both requested by
  the maintainer: (1) topics editor with live "what would match"
  preview, (2) coverage / status overview. No charts, no live ingest
  control, no auth — the dock runs locally against the operator's own
  Postgres. Anything beyond that needs a new decision.
- **Run command:** `streamlit run study_scraper/console/Home.py`. Not
  containerised. No legacy `streamlit_app/` reuse.

### A10. Eval gold set deferred (resolves Q8 partially)
- **Date:** 2026-05-05
- **Decision:** No gold set yet. Build the pipeline first; define the
  gold set after the first end-to-end run produces real candidates the
  maintainer can review and curate.
- **Rationale:** Maintainer answered "gold set later" in Q8.
- **Consequence:** Phase 5 (eval harness) is reordered to come **after**
  Phase 4 (first source end-to-end). The eval-driven success criteria in
  `GOAL.md` remain valid as the eventual bar — they just aren't measured
  until the gold set exists.

### A22. Question registry — topics and questions are one thing (2026-07-07)
- **Decision:** A standing **question registry** (`config/topics/questions.yml`,
  loaded by `study_scraper/questions.py`) sits beside `topics.csv`. Each
  question is a neutral proposition scoped to exactly one topic id. The
  registry is the **declarative source of the monitoring watches**:
  `questions sync` upserts each question as a `watch`, and the existing
  crawl → attribute → **digest** loop answers it from all relevant
  attributions and tracks it over time.
- **Rationale (maintainer, 2026-07-07):** "We have questions and topics —
  this should be ONE thing. All relevant data we collect should be used to
  answer the registered questions. Streamline the logic." `topics.csv`
  already steers collection; questions were only ever emergent (whatever
  the llm-v1 extractor found per document) and ad-hoc (`ask`). The registry
  ties the two halves together: *which subjects we collect for* × *which
  propositions we answer*.
- **Why no new answerer / no new statistics:** `watches` (A-series
  monitoring v1, migration 0009) is already "a registry of standing
  questions answered over the whole corpus". Rather than add a parallel
  surface, the question registry **feeds** it. Answering reuses the shipped
  `search_attributions_semantic → aggregate_findings` path unchanged, so a
  registered question resolves to a **set of question-cluster answers**
  (spread shown, populations kept distinct) — never a single averaged
  number across heterogeneous polls.
- **Why not fold question keywords into collection (rejected):**
  `Topic.all_keywords()` is not on the discovery/scoring path (discovery
  builds queries from `include_keywords + synonyms` directly; scoring uses
  `topic_filter._gather_terms`), so folding question keywords there would be
  a silent no-op; wiring them into the real capped query builders would
  displace topic terms and add false-friend surfaces the per-topic
  `exclude_keywords` never covered. Collection-for-questions is deferred to
  a separate change with its own exclude review. v1 answers the questions
  from the data the topics already collect.
- **Invariants (loader-enforced):** every `topic_id` exists in `topics.csv`;
  question `id` and `query` are each unique across the registry
  (`watches.query` is UNIQUE). A test guards that the shipped registry
  stays consistent with the shipped topics.

### A23. Artifact persistence is environment-aware (fixes dangling `raw_artifact_ref` in CI)
- **Problem (found 2026-07-02):** `fulltext.process_document` writes the
  fetched PDF/HTML to `artifact_local_dir` and stores that filesystem path
  in `studies.raw_artifact_ref`. The scheduled GitHub Action's runner disk
  is destroyed after the job, so every ref written by a CI run points at a
  path that no longer exists anywhere (84 studies after that run). Text and
  claims are safely in Postgres — only the raw-bytes pointer lies.
- **Decision:** a new setting, `persist_artifacts` (env
  `STUDY_SCRAPER_PERSIST_ARTIFACTS`, default `true`). When `false`,
  `process_document` skips the file write entirely and sets
  `raw_artifact_ref` to a `processed:<sha256>` marker instead of a path —
  proof fulltext ran, without claiming a file exists. `list_studies_for_fulltext`
  only checks `raw_artifact_ref IS NULL`, so the marker still removes the
  study from the fulltext queue; nothing else reads the ref as a path.
- **Why not skip setting `raw_artifact_ref` at all:** the queue-exclusion
  query would re-fetch and re-process the same studies every run.
- **Why not upload to Supabase Storage instead (rejected for now):** the
  bucket (`artifact_bucket` setting) already exists as a placeholder but
  wiring real upload is a bigger, separate change (client, bucket
  provisioning, retry policy). This fix is the minimal correctness patch;
  Supabase Storage upload is a follow-up once the bucket is provisioned.
- **Maintainer action needed (`needs-human`):** set
  `STUDY_SCRAPER_PERSIST_ARTIFACTS=false` in the scheduled workflow's env
  (`.github/workflows/scrape.yml` or equivalent) — out of this agent's
  edit scope (`.github/**`).

### A24. Eurobarometer lake source = GESIS catalog, filtered (resolves #35)
- **Date:** 2026-07-15
- **Decision:** Add Eurobarometer as its own lake source
  (`ingest --source eurobarometer`), implemented as the **same public
  GESIS Knowledge Graph SPARQL endpoint** already used by A15's
  `gesis.py` (`data.gesis.org/gesiskg/sparql`, no auth), with the
  catalog query filtered server-side to `schema:Dataset`s whose
  `schema:name` contains "Eurobarometer". Records are emitted under a
  distinct `source_id="eurobarometer"` (not folded into `gesis`), so
  coverage, license, and review-queue tracking for Eurobarometer stay
  independent.
- **Rationale:** GESIS is the official archive for Eurobarometer waves
  (each wave is a ZA-numbered `schema:Dataset` in the same catalog
  `gesis.py` already ingests), so reusing that verified, already-in-repo
  endpoint is lower-risk than standing up a fetch against the EU
  Commission's own Eurobarometer microsite or the general
  `data.europa.eu` open-data portal, neither of which this agent could
  verify has a stable no-auth JSON/CSV endpoint without live web access
  this session. Filtering by title is a coverage-first heuristic (per
  A12); it may need broadening (e.g. `schema:isPartOf` a Eurobarometer
  series URI, if GESIS models one) once real catalog data is inspected.
- **Implementation:** `study_scraper/sources/eurobarometer.py`. Same
  shape as `gesis.py` (fixture + live SPARQL modes sharing one parser,
  payload = sorted triples for stable hashing) but intentionally a
  separate module rather than a `GESISSource` subclass/parameter, since
  `GESISSource`'s catalog query has no filter hook and DAWUM/Eurostat/
  GESIS are each already independent modules in this package. Default
  license fallback: `"GESIS terms of use (Eurobarometer data archive)"`
  (same access-control shape as other GESIS-archived data — metadata is
  public, microdata bytes require GESIS account registration).
- **Deferred (mirrors GESIS's Q19):** actual microdata download (SPSS/
  Stata/CSV bytes for a wave) requires GESIS login and isn't covered
  here — this source only harvests public catalog metadata.
- **Needs-human follow-up:** the fixture
  (`tests/study_scraper/fixtures/eurobarometer/sample.json`) uses
  illustrative ZA numbers/DOIs, not ones verified against
  `search.gesis.org` (no live web access this session) — worth a
  WebSearch pass to swap in confirmed identifiers, same as A15's
  fixture note describes for GESIS.

---

## Open questions

These are non-blocking. Each has a default that ships unless the
maintainer objects.

### Q2. Topic count for v1
**Default (in effect):** Start with the 4 topics already in
`taxonomy.yml` (`steuern`, `klima`, `migration_einwanderung`, `bildung`),
seeded into `topics.csv`. Maintainer can add rows any time.
**Override needed?** Only if you want a different starting set.

### Q9. Success-criteria thresholds
**Default (in effect):** As written in `GOAL.md` — ≥80% coverage on gold
set, ≥90% topic precision, ≥95% required-fields populated, ≥99% record-id
stability, on ≥3 topics.
**Override needed?** Only if you want different numbers. Becomes
measurable once Q8 (gold set) is resolved.

### Q10. Language scope
**Default (in effect):** German + English. Many German-society studies
are published in English (academic ones especially).
**Override needed?** Only if you want to add or drop languages.

### Q16. [SUPERSEDED by A14] How does a "dataset" sit alongside a "study"? (new, A13 follow-on)
Maintainer 2026-05-28 rejected the "table per source" pattern this
question was building toward: "Collect the data as they are first. We
can later think about how to process them." Resolved by A14
(lake-style `source_records` + views).

### Q16-v2. [RESOLVED by A14] Lake `source_records` design
**Context:** Structured sources (DAWUM, GENESIS, Eurostat) deliver
*data*, not just metadata + abstract. A DAWUM poll has columns
`(date, party, percentage, institute, n)`. A GENESIS table has rows
indexed by `(year, region, indicator)`. These don't fit the `studies`
shape — they're not papers.
**Proposal:** Add a `datasets` table that lives alongside `studies`:
  - `dataset` = a structured publication (poll, statistical table, codebook).
  - Same metadata as `studies` (id, canonical_url, source_id, topic_ids,
    title, publisher, publication_date, provenance) PLUS:
    - `format` text ('json' | 'csv' | 'xlsx' | 'rdf' | 'genesis-table' | …),
    - `schema_summary` jsonb describing columns / variables,
    - `row_count` int (when applicable),
    - `download_url` text (separate from canonical_url; where the bytes
      actually live).
  - `dataset_rows` table holds the actual rows for small / curated
    datasets where we want to query the data directly. Large datasets
    stay file-only and we just record the metadata.
  - `claims` table stays — claims now reference either a `study_id` OR
    a `dataset_id` via a discriminator column. Or, simpler: two claim
    tables, `study_claims` and `dataset_claims`.
**Need from you:** Endorse this shape, or send a different one.
(My rec: this shape; small fan-out, claims stays the answer surface.)

### Q11. Supabase provisioning (new — follow-up to A7)
**Default (in effect):** Code is being written behind a config interface
that works against either a hosted Supabase project or a local
`supabase start` / Postgres container. Until you provide credentials,
`make scrape` against live sources won't run end-to-end — but unit tests
and CLI smoke tests will.
**Need from you (when ready to ingest live):** Either (a) a Supabase
project URL + service-role key (placed in `.env`, not committed), or
(b) confirmation that you'll run `supabase start` locally for now.

---

### A25. `PostgresStorage` caches one connection instead of reconnecting per call (resolves #56 remaining criterion)
- **Date:** 2026-07-17
- **Problem:** `PostgresStorage.connection()` opened a brand-new
  `psycopg.connect()` (fresh TCP+TLS+auth round trip to the remote
  Supabase pooler) on *every* call — one per storage method invocation,
  i.e. once per record in `run_lake_ingest`'s loop. That's the dominant
  cost behind the ~1.2-1.4s/record ingest rate documented in #56: at
  that rate, `dawum`'s ~4228 records need ~85 minutes, but the CI
  workflow's per-command `timeout 600` (10 min) kills the process first,
  so `dawum` has structurally never completed a full pass.
- **Decision:** `PostgresStorage` now lazily opens one connection and
  caches it (`self._conn`), reconnecting only if it's missing or
  `.closed`. The `connection()` contextmanager commits on clean exit /
  rolls back on exception itself (previously relied on `with
  psycopg.connect(...) as conn:` doing that plus closing the socket each
  time) so per-call transaction semantics are unchanged — only the
  physical connection is now reused. Verified locally: against a local
  Postgres (no network latency), reused-connection round trips are ~14x
  faster than fresh-connection ones (0.50ms vs 7.23ms/op); against a
  remote host the win is the whole connect+TLS+auth cost per call, i.e.
  most of the observed ~1.2-1.4s/record.
- **Why this is safe:** `PostgresStorage` is constructed once per CLI
  command / Streamlit page render and driven single-threaded/sequentially
  (`cli.py:_storage_from_settings()`, `console/_shared.py`) — no method
  holds a cursor open across a `yield` to a caller, so there's no nested
  or concurrent use of the cached connection within or across calls.
- **Why not a real connection pool (`psycopg_pool`):** would add a new
  dependency and target concurrent access this codebase doesn't have;
  a single cached connection is the smaller, sufficient fix for a
  single-threaded adapter.
- **Not done here:** batching the `upsert_source_record` UPSERT itself
  (still one round trip per record) and raising/removing the
  `.github/workflows/scrape.yml` per-command `timeout` are both still
  open per #56 if connection reuse alone doesn't get `dawum` under the
  10-minute budget — out of this change's scope (`.github/**` is off
  limits for this agent) and left for a follow-up if needed.

### A26. Attribution queue orders registry-topic studies first (resolves #59 item 1)
- **Date:** 2026-07-19
- **Problem:** `attribution_queue` (and `attribute`/`attribute-prompts`)
  ordered purely by `fetched_at DESC`. Every scheduled run only processes
  a fixed-size batch (`--limit`, e.g. 40 in `.github/workflows/attribute.yml`),
  so question-less topics (steuern, bildung) consumed the same LLM budget
  as topics with a registered question in `config/topics/questions.yml`
  someone is actually waiting on an answer for.
- **Decision:** `study_scraper/attribute.py`'s `_target_ids` now fetches a
  wider window from the `attribution_queue` view (`max(limit,
  _QUEUE_SCAN_FLOOR=500)`) and stable-sorts it with `prioritize_queue` so
  rows whose `topic_ids` intersect the question registry's topics come
  first; the rest keep their existing recency order behind them. No
  schema change — the view is unchanged, the reordering happens in the
  Python query layer. Registry loading (`_registry_topic_ids`) is
  best-effort: a missing/malformed `questions.yml` just disables
  prioritization rather than breaking attribution.
- **Not done here:** actually raising `--limit`/cadence so the queue
  trends toward zero (issue #49) — that's a `.github/workflows/
  attribute.yml` change, out of this agent's edit scope.

### A27. Cap honoured `Retry-After` instead of trusting it uncapped (resolves #53)
- **Date:** 2026-07-20
- **Problem:** `study_scraper/http.py::_wait_seconds` slept for the exact
  `Retry-After` value a 429/503 response sent, with no ceiling — unlike
  the exponential-backoff branch a few lines below it, which is capped at
  `_MAX_BACKOFF=30s`. The 2026-07-13 `scheduled-scrape` run stalled ~2.5h
  on a single OpenAlex request under sustained 429s (OpenAlex is known to
  send large `Retry-After` values, e.g. tens of minutes) and the job burned
  its full 5h GH Actions timeout before being force-cancelled.
- **Decision:** honoured `Retry-After` is now `min(retry_after,
  _MAX_RETRY_AFTER)` with `_MAX_RETRY_AFTER=120.0`. Kept deliberately above
  `_MAX_BACKOFF` (30s) since an explicit upstream signal is more trustworthy
  than our own backoff guess and shouldn't be squashed to the same ceiling,
  but still bounded so one rate-limited request can't consume a job's whole
  budget — worst case is `max_attempts - 1` capped waits per call (e.g. 3 ×
  120s = 6 min), not hours.
- **Not done here:** bounding *cumulative* retry time across the whole
  `request_with_retry` call (the issue's second suggestion) — the per-wait
  cap already collapses the observed multi-hour stall to single-digit
  minutes, so the added complexity of a running-total budget wasn't needed
  to fix the reported incident.

### A28. `attribution_attempts` — no-signal studies leave the queue too (mechanism flagged on #49)
- **Date:** 2026-07-21
- **Problem:** `attribution_queue` (A21/migration 0008) only excludes a
  study once it has an `attributions` row. `upsert_attributions` never
  writes a row when the LLM pass finds zero attributable triples for a
  study, so a no-signal study never leaves the queue — it gets
  re-selected (and re-billed against the fixed per-run batch, `--limit
  40` in `.github/workflows/attribute.yml`) on every subsequent run,
  forever, crowding out studies that haven't been tried yet. The
  monitor agent traced this as the likely reason net-new attributions
  per `scheduled-attribute` run kept falling (33 → 14 → 9 → 1) even as
  the queue and claims kept growing (#49, 2026-07-21 update).
- **Decision:** migration 0011 adds `attribution_attempts(study_id,
  model, found, attempted_at)`. `PostgresStorage.upsert_attributions`
  now upserts an attempt row every call, regardless of yield.
  `attribution_queue` excludes studies with a recorded attempt whose
  `found = 0`, in addition to the existing "has an attribution" check.
  Model-blind, like the existing attributions check — retrying a
  no-signal study with a different/future model isn't handled
  differently here.
- **Not done here:** raising `--limit`/cadence so the queue trends
  toward zero even for studies that *do* yield triples (issue #49's
  original ask) — that's still a `.github/workflows/attribute.yml`
  change, out of this agent's edit scope.

### A29. GovData.de (CKAN `package_search`) as a new government lake source (resolves #64)
- **Date:** 2026-07-22
- **Decision:** Add GovData.de as a lake source (`ingest --source
  govdata`), reading CKAN's free, unauthenticated `package_search`
  action (`https://www.govdata.de/ckan/api/3/action/package_search`).
  Live mode is topic-driven — unlike DAWUM/GESIS/Eurobarometer (which
  ingest a whole catalog) or Eurostat (explicit `--code` list), GovData
  is searched per topic using that topic's `include_keywords` (not
  synonyms — the specific terms, e.g. "Erbschaftssteuer", keep results
  relevant; mirrors `bundestag_dip._search_terms`'s reasoning but
  simpler since CKAN's `q=` full-text search doesn't need the
  synonym/include interleaving DIP's `f.titel` exact-match needed).
  `--topic <id>` is therefore required in live mode (checked the same
  way `--code` is required for eurostat); `--from-file` bypasses it.
- **Rationale:** GovData is our first working pure-government source
  (`bundestag_dip` is discovery-only and still broken pending a
  `DIP_API_KEY` rotation, #48) — fills the "government" slot in
  GOAL.md's source-coverage bar. CKAN is free/no-auth/widely-used
  (also powers Open.NRW and other state portals), so low risk of the
  endpoint disappearing.
- **Implementation:** `study_scraper/sources/govdata.py`. Same
  fixture + live shape as the other lake sources; the fixture is the
  literal CKAN response shape (`{"result": {"count", "results"}}`),
  not a custom wrapper, since `package_search`'s JSON is already a
  convenient one-page-per-file shape. Each record captures its own
  `license_title`/`license_id` (default fallback: "Data License Germany
  2.0 (dl-de/by-2-0)", CKAN's stated default) rather than a hardcoded
  blanket license, since datasets can override it. Full dataset payload
  (incl. `resources` download URLs) preserved as-is per A14.
- **Deferred (per #64, coverage-first like A12):** filtering obviously
  irrelevant hits (non-DE, non-dataset resource types) — the lake
  ingest lands raw; filtering is a later view/step.
- **Needs-human follow-up:** wiring `govdata` into the scheduled
  `.github/workflows/scrape.yml` crawl step is out of this agent's edit
  scope (same gap as #65 for eurobarometer) — flag separately once this
  lands.

### A30. Domain-audit source discovery: exclude `doi.org` alongside existing-source domains (resolves #38)
- **Date:** 2026-07-24
- **Decision:** `study_scraper sources-audit` groups every kept study's
  `canonical_url` + provenance `landing_page_url`/`pdf_url` by an
  eTLD+1-approximated registrable domain (`domain_audit.normalize_domain`
  — last two dot-labels after stripping scheme/port/credentials/`www.`;
  no public-suffix-list dependency, good enough for the mostly
  `*.de`/`*.org`/`*.com` hosts this project sees) and lists the domains
  not already covered by a dedicated source (`domain_audit.KNOWN_DOMAINS`:
  openalex.org, ssoar.info, bundestag.de, dawum.de, gesis.org, europa.eu,
  govdata.de), ranked by hit count.
- **Rationale:** `doi.org` is added to the exclusion set even though no
  source is "dedicated" to it. OpenAlex's `canonical_url` is frequently a
  DOI URL (`doi.org/10.xxxx`, a redirector/identifier, not a content
  host), so without excluding it `doi.org` would dominate the report by
  sheer volume while being useless as a "candidate source" — the actual
  publisher domain is what `landing_page_url`/`pdf_url` already surface
  separately for the same study.
- **Implementation:** `study_scraper/domain_audit.py` (pure
  `normalize_domain` + `audit_domains(storage, limit=...)`);
  `PostgresStorage.list_study_urls()`; CLI `sources-audit [--limit]`.
  Read-only, pure aggregation — no schema change.

### A31. OpenAlex: per-page politeness delay + higher retry budget for topics late in a run (partial fix for #71)
- **Date:** 2026-07-27
- **Decision:** `OpenAlexSource` now takes `politeness_delay` (a pause
  before each paginated request after the first, wired from the CLI to
  the existing `http_politeness_delay_seconds` setting) and always calls
  `get_with_retry` with a higher retry budget than the shared HTTP default
  (`_MAX_ATTEMPTS=8`, `_BASE_DELAY=1.0` vs. `http.py`'s 4/0.5) rather than
  changing the shared default.
- **Rationale:** `rente`/`verteidigung` are always the last two topics
  processed in `.github/workflows/scrape.yml`'s per-topic loop (order
  comes from `config/topics/topics.csv`) and consistently lose most/all of
  their OpenAlex candidates to 429s that the shared HTTP default (4
  attempts, ~30s backoff ceiling) can't absorb — see #71. Fixing the root
  cause (reordering topics, or retrying failed topics at the end of the
  run with a cooldown) needs a `.github/workflows/scrape.yml` and/or
  `config/topics/topics.csv` edit, both outside this agent's scope fence
  (`docs/study_scraper/AGENTS.md`). Each per-topic OpenAlex invocation has
  a 900s timeout budget in the workflow and was previously giving up
  after only ~3 short backoff waits; spending more of that idle budget on
  retries (still bounded — `http.py`'s existing `_MAX_RETRY_AFTER=120`
  cap on `Retry-After` still applies) and slowing OpenAlex's own request
  burst rate both reduce 429 pressure without any out-of-scope edit. This
  does not fully resolve #71 (the structural last-in-loop disadvantage
  remains) — left open for a maintainer to reorder topics or add
  end-of-run retry orchestration in the workflow file.
- **Implementation:** `study_scraper/discovery/openalex.py`
  (`politeness_delay`/`sleep` ctor params, per-page `polite_sleep` in the
  cursor loop, `_MAX_ATTEMPTS`/`_BASE_DELAY` passed to `get_with_retry`);
  `study_scraper/cli.py` wires `politeness_delay` from
  `Settings.http_politeness_delay_seconds`. No schema/workflow change.

### A32. Rotate topic-crawl order by GITHUB_RUN_NUMBER inside load_topics() (closes the structural half of #71)
- **Date:** 2026-07-30
- **Problem:** `rente`/`verteidigung` are always the last two topics in
  `.github/workflows/scrape.yml`'s per-topic loop, so they always absorb
  the accumulated OpenAlex rate-limit pressure from the 6 topics
  processed before them in the same scheduled run — A31 made each
  individual OpenAlex call more resilient but didn't change which two
  topics take the brunt of it.
- **First attempt (superseded):** an earlier revision of this fix rotated
  `load_topics()`'s return order by `today.toordinal() % len(topics)`
  unconditionally. Adversarial review caught a real bug: `console/pages/
  1_Topics.py`'s "Save changes to topics.csv" button reads topics via
  `load_topics(csv_path)` and writes them back in that same order,
  intending to preserve the file's original row order. With unconditional
  day-based rotation, every Save on a non-zero-offset day silently
  scrambled `config/topics/topics.csv`'s on-disk order — the console's
  one caller that treats `load_topics()`'s order as ground truth to
  persist, not just to iterate.
- **Decision:** rotate by `int(os.environ["GITHUB_RUN_NUMBER"]) %
  len(topics)` instead of by date, and only when that variable is
  present. `GITHUB_RUN_NUMBER` is set automatically by every GitHub
  Actions job (no workflow edit needed) and increments once per
  scheduled run, giving the same spreading effect as day-rotation across
  consecutive runs. Gating on it means the rotation is a no-op anywhere
  outside an Actions job — local/interactive CLI use, the test suite, and
  critically the console (which only ever runs as a human-launched
  Streamlit process, never inside Actions) all see the literal,
  unmodified CSV order. This removes the console bug at the root instead
  of requiring every caller to opt out explicitly.
- **Why the workflow's `.github/workflows/scrape.yml`/`config/topics/
  topics.csv` weren't touched:** the crawl loop's topic order isn't
  hardcoded there — it's computed via `TOPICS=$(python -c "...
  load_topics(get_settings().topics_csv_path)...")` with no extra
  arguments, so whatever `load_topics()` returns for that exact call is
  what the loop uses. That's the only lever inside `study_scraper/**`
  that reaches the workflow's loop order without an out-of-scope edit.
- **Implementation:** `study_scraper/topics.py` (`load_topics`);
  `tests/study_scraper/test_topics.py::TestLoadTopicsRotation` (no-op
  outside Actions, deterministic rotation + wrap-around, membership
  preserved). Complements A31 rather than replacing it: A31 makes each
  topic's OpenAlex call more resilient; A32 stops the same two topics
  from always being the ones that need that resilience.

### A33. Eurostat default dataset codes live in `Settings`, not a new config file (resolves #84)

- **Date:** 2026-08-01
- **Problem:** `ingest --source eurostat` (live mode) required `--code` on
  every invocation or it raised `BadParameter` — the dataset-code list
  wasn't config-driven anywhere, unlike topics (`topics.csv`) or
  questions (`questions.yml`). ROADMAP.md's "config-driven crawling" item
  called this out as the remaining piece of that pattern.
- **Decision:** added `Settings.eurostat_default_codes` (comma-separated
  str, default `"env_air_gge,nrg_bal_s"` — the two codes already in use)
  and an `eurostat_codes` property that splits/strips it. `cli.py`'s new
  `_resolve_eurostat_codes(explicit, from_file)` helper falls back to
  `get_settings().eurostat_codes` only when `--code` is empty and
  `--from-file` isn't used; explicit `--code` still wins.
- **Why not a `config/` file (matching `topics.csv`'s pattern):**
  `config/**` is outside this agent's edit scope (same restriction noted
  on #50) — adding a new file there isn't buildable by this agent. A
  `Settings` field with an env-var override achieves the same "don't
  hardcode codes at the call site" goal without a new file, at the cost
  of not being a maintainer-editable CSV the way `topics.csv` is. If the
  maintainer wants the CSV-editable version later, this field's default
  can be swapped for a `config/`-backed path the same way
  `topics_csv_path`/`questions_yaml_path` work.
- **Not done here:** simplifying `.github/workflows/scrape.yml`'s eurostat
  invocation to drop its explicit `--code` args (out of this agent's edit
  scope) — this change only makes that simplification *possible* later,
  it doesn't apply it.

### A34. Eurostat JSON-stat typed projection lives in Python, not a SQL view (resolves #86)

- **Date:** 2026-08-02
- **Problem:** ROADMAP.md P1 item 6 asked for a typed-row projection of
  the Eurostat JSON-stat 2.0 payloads `eurostat.py` stores as-is in
  `source_records.payload` (A14), matching the `dawum_polls`/
  `dawum_poll_results` lake-then-view pattern (migration 0005).
- **Decision:** decoding JSON-stat's `id`/`size`/`dimension`/`value`
  encoding (a linear index over an N-dimensional category space, with
  a sparse-object *or* dense-array `value`) into typed rows in pure SQL
  would need per-dataset mixed-radix index arithmetic over `jsonb` —
  correct but fragile, hard to unit-test, and would need one bespoke
  view per dataset shape (env_air_gge and nrg_bal_s already differ).
  Shipped instead as `study_scraper/jsonstat.py::flatten_jsonstat`, a
  pure Python decoder generic over any JSON-stat 2.0 payload, backed by
  `PostgresStorage.get_source_record_payload` (fetches the raw payload
  for one lake row) and surfaced via `eurostat-table --code <code>`.
- **Why not a SQL view:** the decode logic is the same regardless of
  which dataset code it runs against — a Python function tested against
  small hand-built fixtures (dense array, sparse object, a dimension
  Eurostat elides from `dimension` entirely, both `category.index` shapes)
  is easier to verify correct than N per-dataset SQL views, and doesn't
  grow with the dataset-code list the way per-table views would (see A33
  — that list is still just 2 codes). If a dataset's typed rows need to
  be *joined* against other tables in SQL later, a view wrapping this
  same decode logic (e.g. via a set-returning PL/pgSQL function, as
  migration 0006 already does for title similarity) is the natural next
  step — not precluded by this shape.
- **Not done here:** wiring `flatten_jsonstat` into `export.py` or a
  console page — the CLI command is the "queryable" surface #86 asked
  for; a dock page can follow once there's an actual access pattern
  (same "views added when the pattern demands it" rule from migration
  0005's design note, applied to this Python-side equivalent).

### A35. `bundestag_dip` switched to the no-key `bundestag.de/dip-api` mirror (resolves #48, informs #89)

- **Date:** 2026-08-03
- **Problem:** `search.dip.bundestag.de/api/v1` — the canonical DIP host
  `bundestag_dip.py` called — has 401'd on every request for 5+ weeks
  (#48): the shared public key published in the DIP docs rotated/expired,
  and a personal key needs a maintainer to email
  infoline.id3@bundestag.de. Result: `bundestag_dip` produced 0 studies
  across 64 crawl runs. #89 asked whether `bundestag.de/services/opendata`
  (bulk Plenarprotokoll/Drucksache XML/JSON dumps) could be a no-key
  hedge.
- **Finding:** the opendata page's "XML/JSON-Version zum Herunterladen"
  links resolve to `https://www.bundestag.de/dip-api/api/v1/...` —
  the *same* DIP backend, mirrored on the public bundestag.de web host,
  reachable with no `apikey` at all. Verified live (2026-08-03):
  `GET /dip-api/api/v1/drucksache?f.titel=Klimaschutz&format=json`
  returns the identical schema (`numFound`, `documents`, `cursor`,
  `fundstelle`, `urheber`, ...) as the official host, with working
  `f.titel` filtering and cursor pagination (confirmed two full pages,
  no id overlap, cursor advances) — and it isn't disallowed by
  `bundestag.de/robots.txt`.
- **Decision:** changed `bundestag_dip.py`'s `DEFAULT_BASE_URL` from
  `https://search.dip.bundestag.de/api/v1` to
  `https://www.bundestag.de/dip-api/api/v1`. No parser changes needed —
  `_doc_to_candidate` already expects exactly this response shape.
  `apikey`/`DIP_API_KEY` resolution is kept (harmless extra param against
  the mirror) so `base_url` can be pointed back at the official host with
  a personal key if the mirror ever goes away.
- **Why this over #89's original bulk-XML-dump proposal:** the bulk
  Plenarprotokoll/Drucksache dumps are per-document full-text files with
  no server-side topic filter — using them would mean downloading and
  regex-filtering the whole electoral period locally, a much larger and
  more fragile lift than reusing the existing `f.titel`-filtered,
  cursor-paginated parser this module already has. The mirror gives the
  exact same search-by-topic behavior #48 already relied on, just without
  the broken key.
- **base-search.net (#88) does NOT have an equivalent no-key mirror** —
  checked and rejected separately; see the #88 comment thread (its API
  requires a registered access key/IP-allowlist, unlike this one).

### A36. `status` distinguishes an aborted run from an in-progress one by `notes`, not `finished_at IS NULL` alone

- **Date:** 2026-08-04
- **Problem:** `pipeline.py::run_one` leaves `finished_at` NULL and sets
  `notes = "aborted: ..."` when a source raises mid-crawl (e.g. #48's
  401s), so `build_status`/`status --json` needed to count those rows as
  failed rather than a silently "successful" `seen=0 errors=0` row. An
  earlier draft of this fix flagged *any* `finished_at IS NULL` row as
  failed, but `ingest.py::run_lake_ingest` also leaves `finished_at` NULL
  for the entire duration of a healthy, still-running lake ingest (it
  inserts the `crawl_runs` row early so `discovery_run_id` has an FK
  target, then fills in `finished_at` in a `finally` block once the run
  completes) — that in-progress window was misreported as `ERR`, which
  would make `agent-monitor.yml`'s scheduled `status` check file spurious
  tickets for a long-running (worst case ~4h+) `dawum` ingest.
- **Decision:** a run only counts as aborted/failed via the
  `finished_at IS NULL` path when `notes` also starts with `aborted:`
  (`COALESCE(notes, '') LIKE 'aborted:%'` in SQL; the equivalent
  `str.startswith` check in `format_text`) — `errors > 0` still fails a
  run independently of `notes`. `COALESCE` is required because plain
  `notes LIKE 'aborted:%'` evaluates to SQL `NULL` (not `false`) when
  `notes IS NULL`, which silently drops the row from *both* the
  `successful` and `failed` filtered counts — caught by
  `test_status_does_not_flag_in_progress_lake_run_as_failed` run against
  real Postgres before this fix.
- **Note re #48:** the issue this originally tracked is now closed by a
  different, unrelated fix (#91 — `bundestag_dip` switched to a no-key
  mirror), so this PR no longer references it as a maintainer-action
  tracking issue; the aborted-vs-failed distinction stands on its own as
  general pipeline-observability correctness.

### A37. DOAJ scouted as a BASE alternative (#88) and rejected — `robots.txt` disallows `ClaudeBot`

- **Date:** 2026-08-05
- **Problem:** #88 (BASE as a third `studies`-table catalog source) is
  blocked on an access key (A35's closing note). `GOAL.md`'s ≥3-sources
  topic-coverage bar is still unreachable with only `openalex`+`ssoar`
  feeding `studies`, so before self-proposing other work this pass
  scouted DOAJ (Directory of Open Access Journals,
  `doaj.org/api/search/articles/<query>`) as a same-shape alternative:
  free-text query, JSON, page/pageSize pagination (max pageSize 100).
- **Finding:** the API itself is genuinely unauthenticated and live —
  verified 2026-08-05 with real queries (e.g. `climate policy germany`
  returned a directly on-topic German public-opinion study). But
  `doaj.org/robots.txt` carries an explicit
  `User-agent: ClaudeBot` / `Disallow: /` entry — separate from, and
  stricter than, its general `User-agent: *` allow (which itself sets
  `Content-Signal: ai-train=no`). This developer agent runs on Claude;
  building automated fetching against a site that has specifically
  opted Claude's crawler out, under a different declared User-Agent
  string, would be evading that opt-out rather than respecting it.
- **Decision:** not building a DOAJ source. No other no-key catalog
  candidate has been identified for #88's goal as of this date — the
  next candidate needs both (a) a genuinely open API (verify live, not
  from docs/memory — BASE's own docs implied "free API" but the actual
  endpoint access-key-gates) and (b) a `robots.txt` that doesn't
  specifically exclude AI/Claude crawlers.

### A38. CORE accepted as the third `studies`-table catalog source (resolves #88's goal via #94)

- **Date:** 2026-08-07
- **Problem:** #88 (BASE) and DOAJ (A37) were both scouted and rejected
  as candidates to satisfy `GOAL.md`'s ≥3-sources topic-coverage bar —
  only `openalex`+`ssoar` fed `studies`. Continued the search for a
  no-key, non-excluding academic index.
- **Finding:** CORE (`api.core.ac.uk/v3/search/works/`, the COnnecting
  REpositories aggregator) answers unauthenticated queries with real
  `200` JSON — title, abstract, authors, DOI, `publishedDate`/
  `yearPublished`, `downloadUrl` all populated; only `fullText` is
  withheld (`"Not available for public API users."`, itself evidence
  of an intentional keyless tier, not an oversight/loophole). Verified
  live 2026-08-07 with German policy queries (e.g. `"Klimaschutz" OR
  "Energiewende"` surfaced on-topic results — "Klimaschutz und
  Energiewende", "Ökosystembasierte Klimapolitik für Deutschland" — as
  the top hits despite `totalHits` in the tens of millions, i.e. CORE's
  relevance ranking works the same way OpenAlex's `search=` does: OR
  the terms, let ranking do the precision work, and let the existing
  stage-1 `topic_filter` do the real keep/drop downstream). Checked
  both `core.ac.uk/robots.txt` and `api.core.ac.uk/robots.txt` — neither
  carries a `Disallow` line for any user-agent (unlike DOAJ's explicit
  `ClaudeBot` exclusion in A37), only the generic Cloudflare
  "content-signals" preamble. The anonymous tier is rate-limited
  (`x-ratelimit-limit: 10`, observed intermittent 429s under burst
  traffic from repeated manual verification calls) but that's exactly
  what `study_scraper/http.py`'s shared `get_with_retry` (honours
  `Retry-After`, exponential backoff) already exists to absorb — no
  source-specific handling needed, same as OpenAlex/DIP.
- **Decision:** shipped `study_scraper/discovery/core_search.py`
  (issue #94), mirroring `openalex.py`'s shape: OR-joined topic
  keywords into CORE's `q` param, `offset`-paginated, live +
  `--from-file` fixture modes sharing one parser. `canonical_url`
  prefers a `https://doi.org/<doi>` form when CORE returns a bare DOI
  (unlike OpenAlex, CORE's `doi` field has no URL prefix), then
  `downloadUrl`, then CORE's own `core.ac.uk/works/<id>` page — same
  fallback order as OpenAlex's DOI → openalex-id chain. CLI: `run
  --source core --topic <id>`. Not wired into
  `.github/workflows/scrape.yml`'s scheduled crawl in this PR — same
  maintainer-follow-up gap as Eurobarometer/GovData (#65/#74).

### A39. robots.txt actually enforced, scoped to `fulltext.py` only (self-propose)

- **Date:** 2026-08-10
- **Problem:** `Settings.respect_robots_txt` (`config.py`, default `True`)
  has existed since #32/#43 and `ROADMAP.md`'s "Production craft"
  section claimed it as "the robots.txt floor" for politeness — but no
  code anywhere ever read it. It was dead config; nothing checked
  robots.txt before fetching.
- **Decision:** enforce it, but only in `study_scraper/fulltext.py`'s
  `fetch_url` (the reference-follower/PDF/HTML fetch loop), not inside
  the discovery source clients (`ssoar.py`, `openalex.py`, `dawum.py`,
  `eurostat.py`, `gesis.py`, `core_search.py`, `bundestag_dip.py`).
  `fulltext.py` is the one path in this codebase that behaves like a
  general web crawler — it fetches arbitrary publisher/think-tank hosts
  discovered from `canonical_url`/`doi`, exactly the case robots.txt
  exists for. The discovery sources instead call their own documented,
  intentionally-public APIs (OAI-PMH, REST, SPARQL) at a handful of
  fixed hosts we already researched individually (see A35/A37/A38) —
  robots.txt doesn't meaningfully apply there and adding the check
  would just be one more thing that can 404-and-silently-pass or block
  a legitimate API call.
- **Implementation:** `study_scraper/http.py::robots_allowed` fetches
  `{scheme}://{host}/robots.txt` fresh per call (no cross-call cache,
  matching this module's existing per-request-client design) and
  fails open — missing/unreachable/unparsable robots.txt means
  allowed, the standard opt-out convention. `fetch_url` raises
  `RobotsDisallowed`, which `run_fulltext` catches as a distinct
  `robots_disallowed` status (retried next run, like `fetch_error`,
  rather than permanently flagged like `no_fetchable_url` — a host's
  robots.txt can change).

### A40. A35's no-key `bundestag.de/dip-api` mirror expired — `bundestag_dip` is 401ing again (#106)

- **Date:** 2026-08-13
- **Problem:** #106 reported all 8/8 `bundestag_dip` topic runs failing
  again with `401 Unauthorized` in the 2026-08-13 `scheduled-scrape` run,
  against the no-key mirror A35 switched to on 2026-08-03. The mirror had
  worked for at least two scheduled runs (2026-08-06, 2026-08-10,
  `errors=0` across all 8 topics each day) before regressing.
- **Finding:** verified live (2026-08-13) with three requests: the mirror
  with no `apikey` param, the mirror with the stale `PUBLIC_API_KEY`
  query param still hardcoded from A35, and the canonical
  `search.dip.bundestag.de` host. All three now return the identical
  401 body — `{"code":401,"message":"An API key is required to access
  this service. ..."}`. This rules out A35's own #106-anticipated
  "stray apikey param" theory: the mirror itself has started enforcing
  auth exactly like the canonical host, independent of any particular
  query param. Not something `bundestag_dip.py` can route around by
  itself — this converges back to #48's original blocker.
- **Decision:** no code fix (there's no client-side bug to fix — see
  Finding). Documenting per #106's acceptance criteria: the mirror is
  **not** a durable no-key hedge, and restoring `bundestag_dip` needs a
  maintainer-obtained personal `DIP_API_KEY` (email
  infoline.id3@bundestag.de per the DIP help page), set as a repo/
  workflow secret. Updated the module docstring in
  `study_scraper/discovery/bundestag_dip.py` to match. Left
  `DEFAULT_BASE_URL` pointed at the mirror (harmless either way now that
  both hosts require a key, and the mirror is still the one A35 verified
  has working `f.titel` filtering and cursor pagination) — whoever adds
  a real `DIP_API_KEY` should re-verify whether the mirror accepts it
  before assuming the canonical host is needed instead.

### A41. GESIS/Eurobarometer SPARQL sources now retry transient failures too (#108)

- **Date:** 2026-08-14
- **Problem:** every other source (`ssoar`, `openalex`, `bundestag_dip`,
  `core_search`, `dawum`, `eurostat`, `govdata`) routes HTTP through
  `http.py`'s `get_with_retry` (jittered exponential backoff, honours
  `Retry-After` on 429/5xx, #32). `gesis.py` and `eurobarometer.py` called
  `SPARQLWrapper.query().convert()` directly with no retry — a transient
  hiccup on `data.gesis.org/gesiskg/sparql` would zero out the whole run
  in one shot, the same failure mode #100 saw for SSOAR but with no
  cushion at all.
- **Decision:** added `http.call_with_retry`, a transport-agnostic sibling
  of `request_with_retry` that takes a zero-arg callable and a tuple of
  retryable exception types (no `Retry-After` support, since
  SPARQLWrapper's exceptions don't carry response headers the way
  `httpx`'s do). `gesis.py`/`eurobarometer.py` wrap
  `sw.query().convert()` in it, retrying on `EndPointInternalError`
  (SPARQLWrapper's name for HTTP 500), raw `HTTPError` (covers 429/502/
  503/504 — SPARQLWrapper already turns 400/401/404/414 into distinct
  non-retryable exception subclasses, so a bare `HTTPError` can't be one
  of those), and `URLError` (connection-level failures). This mirrors
  `RETRYABLE_STATUS`'s reasoning exactly without needing a new constant.

### A42. Reference-follower step 2 tags candidates `discovery_method = "reference_follower"` in `provenance`, not a new `Candidate` field (#136)

- **Date:** 2026-08-31
- **Context:** `study_scraper follow --fetch --topic <id>` (A20) already
  diffed known-vs-pending OpenAlex work IDs and fetched them through
  `OpenAlexSource(work_ids=...)` + the normal `run_one` pipeline —
  step 2's core mechanics existed, but nothing distinguished a
  citation-follow hit from a direct keyword-search hit once it landed
  in `studies`, and there were no tests for the diffing/batching/
  pipeline-conformance behavior #136 asked for.
- **Decision:** rather than adding a `discovery_method` field to
  `Candidate` (a schema change every source would need to populate),
  `OpenAlexSource._work_to_candidate` stamps
  `raw["discovery_method"] = "reference_follower"` only when
  `self._work_ids` is set (i.e. never in normal search mode), and
  `pipeline._candidate_to_study` propagates it into
  `Provenance` the same way it already does for `openalex_id` /
  `referenced_works` / `pdf_url` etc. — no new column, queryable via
  `provenance->>'discovery_method'`. Also had `fetch_references` pass
  `settings.http_politeness_delay_seconds` into its `OpenAlexSource`
  (it previously used the class default of `0.0`), so follower batches
  observe the same per-page pacing A31 established for topic search
  runs instead of bursting the shared OpenAlex rate-limit budget.
  Added `tests/study_scraper/test_follow.py` (ID diffing, `FETCH_BATCH`
  batching via a stubbed source/pipeline, and an end-to-end fixture run
  asserting the tag + idempotent re-run) and two `work_ids`-mode cases
  in `test_openalex.py`. Scheduling `follow --fetch` into
  `.github/workflows/scrape.yml` is out of scope (`.github/**` edit) —
  flagged `needs-human` in the PR for the maintainer to wire up.

### A43. BMAS Rentenbestandsstatistik lake source: CSV-only, no `openpyxl` (#137)

- **Date:** 2026-09-01
- **Context:** #137 scouted BMAS's pension-recipient statistics
  (Rentenbestandsstatistik) as a new free, no-auth lake source. Each
  reporting year ships one combined Excel file plus (for 2021-2024,
  confirmed live) 24 individual CSV tables. Building the Excel path would
  need `openpyxl`, which isn't in `pyproject.toml`; adding it means
  editing the root `pyproject.toml`, outside the developer agent's scope
  fence (`study_scraper/**`/`tests/**`/`docs/study_scraper/**` only).
- **Decision:** `study_scraper/sources/bmas.py` (`source_id="bmas"`)
  ingests only the per-year CSV tables, using stdlib `csv` plus the
  already-vendored `beautifulsoup4` (used elsewhere for `pdf_resolver.py`/
  `fulltext.py`) to discover download links on each year's index page.
  Two findings from testing live against the real site (2026-09-01):
  (1) the response's `content-type` header claims `charset=UTF-8` but the
  body is actually ISO-8859-1 (German umlauts fail UTF-8 decoding,
  succeed as Latin-1); (2) BMAS's download links aren't plain `<a href>`
  but a custom `<pp-link href="...">` web component, so link discovery
  scans every tag with an `href` attribute rather than filtering to `<a>`.
  Payload is the raw parsed CSV grid (list of rows) preserved as-is (the
  files open with several title/source rows before the real header row,
  so there's no single well-defined header to project out at ingest
  time -- a later SQL view's job, per A14). License is recorded as `None`:
  the page states no license anywhere (checked live), so a blanket
  license would be a guess. `--year` is repeatable on `ingest --source
  bmas`, defaulting to 2024 (the most recent year with CSVs; 2025 only
  has the combined Excel so far). Live mode verified in the PR against
  the real site.

### A44. Reference follower scopes `pending_references` to the citing study's own topic

- **Date:** 2026-09-03
- **Context:** `follow --fetch --topic <id>` (A42/#136) calls
  `pending_references()` with no topic filter, so it returned every
  unfetched OpenAlex work ID cited by *any* ingested study, across all
  8 topics, then ran the whole batch through a single topic's filter.
  A run for `--topic rente` would spend most of its `FETCH_BATCH`-sized
  fetch budget on works cited by `klima`/`wohnen`/etc. studies that had
  no realistic chance of matching `rente`'s keywords — diluting the
  follower's effectiveness for every topic, worst for topics whose
  citation graph is small relative to the others'.
- **Decision:** added an optional `topic_id` parameter to
  `pending_references()` that restricts the *citing* studies (not the
  candidate work itself, which we don't have metadata for yet) to
  `topic_id = ANY(topic_ids)`, and `fetch_references()` now always
  passes `topic_id=topic.id`. The dry-run CLI listing (`follow`
  without `--fetch`) and the console's "Candidate studies" page keep
  calling `pending_references()` with no topic — they're informational
  views over the whole graph, not a fetch about to spend a specific
  topic's budget. Caught by adding
  `tests/study_scraper/test_follow.py::TestPendingReferences::test_topic_id_scopes_to_citing_studies_own_topic`
  and running the DB-gated `test_follow.py` suite against a real
  Postgres (not just the default no-DSN skip path) — which also
  surfaced a latent, unrelated bug in the same file's `_seed_study`
  test helper: every seeded study shared the literal title `"Seed
  study"`, which migration 0006's title-near-duplicate dedup (exact
  match, permissive on NULL `publication_year`) silently collapsed
  into one row, so `test_diffs_known_vs_unknown_ids` had never
  actually verified what it claimed to when run for real. Fixed by
  deriving the fixture title from `canonical_url` so each seeded study
  is genuinely distinct.

### A45. Eurostat oversized datasets record a `payload_uri` pointer instead of vanishing (#153)

- **Date:** 2026-09-07
- **Context:** self-propose pick this cycle — the two open `agent:task`
  issues (#150 Eurobarometer lake→attributions, #151 Bundesfinanzministerium
  Datenportal) both turned out non-buildable on investigation (see their
  issue comments: #150's premise assumed percentage data the source
  never carries; #151's target domain is behind Radware bot management
  and the same catalog is already reachable via the existing `govdata`
  source), so fell back to `ACCURACY.md`'s deferred backlog per the
  developer-agent skill. Picked up F7's Eurostat half: `EurostatSource`'s
  `max_bytes` size guard (A14.1, added for the `nrg_bal_s` MemoryError)
  returned `None` with only a `LOGGER.warning` on an over-size response.
  `iter_records` then `continue`d — the dataset code was never counted
  in `candidates_seen`, never written to `source_records`, and left no
  trace an operator could see post-hoc. `tests/study_scraper/
  test_eurostat_fetch.py` had a test asserting exactly this silent-drop
  behavior (`recs == []`), so it wasn't a regression, just untested-as-
  a-loss original behavior.
- **Decision:** migration 0005's `source_records.payload_uri` column
  ("Storage URI for binary / oversized payloads") already exists for
  exactly this case and `SourceRecord.build()` already requires exactly
  one of `payload`/`payload_uri`. An over-size dataset now yields a
  `SourceRecord` with `payload=None`, `payload_uri` set to the Eurostat
  databrowser view URL for that code, and `provenance={"oversized":
  True, "byte_size": ..., "max_bytes": ...}` — visible in the lake and
  the dock's Lake page (`console/pages/3_Lake.py` already renders
  `payload_uri` specially). `content_hash` is computed from the real
  downloaded bytes (not fabricated), so a later re-fetch under a
  narrower filter still registers as a genuine change. The normal
  (under-limit) path's hash is unchanged — still the canonical
  sorted-keys JSON re-hash, not the raw response bytes, so upstream
  whitespace/key-order noise between fetches doesn't cause spurious
  "changed" detections there.
- **Also fixed while in the neighborhood:** `tests/study_scraper/
  test_eurostat.py` and `test_gesis.py` both had a module-level
  `pytestmark = pytest.mark.skipif(not TEST_DSN, ...)` that applies to
  *every* test in the file, not just the integration ones below it —
  silently skipping each file's ~10-30 pure fixture-parser unit tests
  whenever `STUDY_SCRAPER_TEST_DSN` is unset (i.e. every normal CI run).
  This was flagged as a known latent issue in `test_eurobarometer.py`'s
  own history ("test_gesis.py and test_eurostat.py use the module-level
  form and appear to have the same latent issue; out of scope to fix
  here") but never picked up. Fixed both by scoping the marker to a
  `TestLakeIngestIntegration` class, matching `test_bmas.py`/
  `test_eurobarometer.py`'s existing pattern — confirmed via
  `STUDY_SCRAPER_TEST_DSN= pytest tests/study_scraper/test_eurostat.py
  tests/study_scraper/test_gesis.py` that all pure-parser tests now run
  (33 passed vs. all-skipped before), and via a local docker-compose
  Postgres that the integration classes (previously *never* exercised
  in this sandbox either) pass for real.

### A46. Scoped the remaining module-level `pytestmark` DB-skip markers to their integration tests only (#166)

- **Date:** 2026-09-16
- **Context:** self-propose pick this cycle — every open `agent:task`
  issue was already `needs-human` (secrets, `.github/**`, or
  `config/**` edits no agent can make), and #163 (the top ROADMAP
  item, lazy `bs4` import) had already shipped and merged. A45/#153
  fixed this exact pytest gotcha (a bare module-level `pytestmark =
  pytest.mark.skipif(not TEST_DSN, ...)` silently skips *every* test
  in the file, not just the ones physically below it) in
  `test_eurostat.py`/`test_gesis.py`, but explicitly didn't audit the
  rest of the suite. Auditing the remaining files with the module-level
  form found the same bug, unfixed, in `test_storage.py`
  (`TestResolveDatabaseUrl`, 4 tests), `test_dedup.py`
  (`TestNormalizeDoi`, 8 cases), `test_attributions.py` (`TestSchema`
  / `TestBuildPrompt` / `TestParseResponse` / `TestAttributionId` plus
  5 mocked-client tests), `test_fulltext.py` (`TestSniffKind` /
  `TestTextExtraction` / `TestPersistArtifactsSetting` /
  `TestFulltextClaims`, 12 tests — with a literal, false "Pure-Python
  parts always run" comment directly above them), and `test_claims.py`
  (`TestExtractor` / `TestValueParsing`, 15 tests — same false "always
  run" comment). `.github/workflows/ci-study-scraper.yml` runs exactly
  `python -m pytest tests/study_scraper -o addopts="" -q` with no
  `STUDY_SCRAPER_TEST_DSN`, so these ~40 pure-unit tests were silently
  skipped on every real CI run, not just in this sandbox.
- **Decision:** for files where the DB tests were already grouped into
  classes (`test_storage.py`), moved the marker to a
  `pytestmark = _SKIP_NO_DB` class attribute on each DB-dependent
  class, matching A45's `TestLakeIngestIntegration` pattern. For files
  where the integration tests are bare top-level functions
  (`test_dedup.py`, `test_attributions.py`, `test_fulltext.py`,
  `test_claims.py`), applied `@_needs_db` as a per-function decorator
  instead of restructuring them into a class (smaller diff, no
  reindentation risk). In both cases the file's `_clean*` fixture also
  lost its module-wide `autouse=True` (which — independent of the
  `pytestmark` scope — would otherwise still instantiate a real
  `PostgresStorage` for the newly-unskipped pure tests) and gained an
  explicit `@pytest.mark.usefixtures(...)` alongside the skip marker on
  each DB test instead.
- **Verified:** `STUDY_SCRAPER_TEST_DSN` unset —
  `python -m pytest tests/study_scraper -o addopts="" -q` went from
  435 passed/201 skipped to **493 passed/143 skipped** (58 previously-
  silent pure tests now actually execute). Against a local
  docker-compose Postgres, `STUDY_SCRAPER_TEST_DSN` set — 636 passed,
  0 errors (all the same integration tests that ran before still run
  and pass; none went from "skipped" to "erroring for lack of a real
  DB").

### A47. OpenAlex 429s across a whole run: max page size + polite-pool `mailto` (#184)

- **Date:** 2026-09-26
- **Context:** #184 reported 46-51 `429 Too Many Requests` per scheduled
  run, hitting a different topic each time (klima, steuern) rather than
  always the same tail topics — unlike #71/#81's structural last-in-loop
  starvation, which A32's topic-rotation already addresses. That pointed
  at overall request *volume* rather than ordering: at the old
  `DEFAULT_PER_PAGE=25`, a per-topic `--limit 400` crawl cost 16 paginated
  requests, and `scrape.yml` runs that for all 8 topics every run — ~128
  OpenAlex requests per run for this source alone, before `bundestag_dip`
  or the reference-follower step. Also, no call site ever passed OpenAlex
  a `mailto`, so every request landed in OpenAlex's stricter,
  unauthenticated "common pool" rather than the "polite pool" contact
  emails unlock.
- **Decision:** two independent, additive levers, both entirely inside
  `study_scraper/**` (no workflow/secret change, so they take effect on
  the very next scheduled run):
  1. Raise `OpenAlexSource`'s `DEFAULT_PER_PAGE` to OpenAlex's own
     ceiling (200, `MAX_PER_PAGE`) — same data, 8x fewer requests per
     topic (16 -> 2 pages for a 400-row crawl).
  2. Add `Settings.openalex_mailto`, defaulted to the maintainer's public
     GitHub noreply address (already the visible git-commit contact on
     every commit in this repo, so not a secret), and wire it through
     both OpenAlex call sites (`cli.py`'s `run --source openalex` and
     `follow.py`'s reference-follower). `Settings` env-override still
     works for anyone who wants a different contact.
  Not fixed here: whether these two are *sufficient* to reach the
  issue's 0-429 acceptance bar depends on live-run evidence the sandbox
  can't produce; if 429s persist after this ships, the next lever is
  probably lowering `--limit`/topic or adding a cross-topic shared rate
  budget in `scrape.yml` (workflow edit, human-owned).
- **Verified:** `python -m pytest tests/study_scraper -o addopts="" -q`
  — 519 passed, 138 skipped (0 failed). New tests assert the live-request
  path sends `per-page=200` by default, sends `mailto` when configured,
  and omits it when not; a config test asserts the default contact is
  non-empty and env-overridable.

### A48. Attribution queue: round-robin by source within each priority group

- **Date:** 2026-09-27
- **Context:** reproduced live against the real (Supabase) Postgres:
  `attribution_attempts` showed 40/40 studies found 0 attributions on
  both 2026-09-23 and 2026-09-25, and every one of those 80 attempts was
  a `bundestag_dip` study. Root cause: `bundestag_dip`'s 2026-09-24 crawl
  landed a huge, near-simultaneously-`fetched_at` burst (up to 200
  studies/topic) across `klima`/`atomkraft`/`migration_einwanderung`/
  `rente`/`wohnen`/`verteidigung` — exactly the topics that have
  registered questions, so A26's registry-topic-first split (#59) put
  the entire burst at the very front of the queue, ahead of the
  `ssoar`/`openalex` backlog sitting in `steuern`/`bildung` (no
  registered question there). Within the registry-priority group the
  queue was still plain recency order, so a single source's burst could
  fill an entire run's fixed batch. Checking whether that's actually
  wasted spend: across all attribution history, `bundestag_dip` has
  yielded 1 attribution from ~94 attempts vs. `ssoar` 36 from 13 studies
  and `openalex` 79 from 25 — Drucksachen are government policy
  documents, essentially never containing a `(question, position,
  percentage)` opinion triple, so a `bundestag_dip`-only batch is
  close to a guaranteed zero-yield run.
- **Decision:** `attribute.py::prioritize_queue` now round-robins by
  `source_id` within each of its two groups (registry-topic-first,
  then the rest) instead of leaving each group in plain recency order —
  same shape as A32 (crawl topic-rotation) and #182/#183 (reference-
  follower's deterministic order starving the fetch budget on one dead
  slice). This doesn't exclude or deprioritize `bundestag_dip` (no
  policy call about its long-term value, which stays a maintainer/
  product-lead judgement) — it just guarantees a fresh burst from one
  source can't push every other source's queued study behind the
  entire burst on every subsequent run.
- **Known limitation:** round-robin gives turn-based fairness, not
  proportional fairness — verified live, the registry-priority group
  right now is 44 `bundestag_dip` vs. 1 `ssoar` + 1 `openalex`, so the
  next batch is still ~38 `bundestag_dip`. The fix's value is mostly
  forward-looking: every future `bundestag_dip` crawl burst (the
  source runs on the normal biweekly schedule) will be diluted the
  same way instead of repeating this exact starvation pattern.
- **Verified:** `python -m pytest tests/study_scraper -o addopts="" -q`
  — 521 passed, 138 skipped (0 failed, 2 new). New tests cover
  `_round_robin_by_source`'s interleaving and `prioritize_queue`'s
  round-robin-within-each-group behavior; all pre-existing
  `prioritize_queue`/`_target_ids` tests pass unchanged (their fixture
  rows share one implicit `source_id=None` group, so round-robin is a
  no-op for them).

### A49. Attribution queue: demote near-zero-yield sources behind all others (#191)

- **Context:** A48's round-robin left a known limitation — with 44
  `bundestag_dip` vs. 1 `ssoar` + 1 `openalex` queued, a batch of 40 was
  still ~38 `bundestag_dip`. Live 2026-10-05: 1/40 yield, backlog 476
  (#49). History: `bundestag_dip` 1 attribution from ~94 attempts.
- **Decision:** `attribute.py::demote_low_yield_sources` stable-partitions
  the final ordering in `_target_ids` so sources in `_LOW_YIELD_SOURCES`
  (`{"bundestag_dip"}`) only fill slots left after every other source.
  Nothing is excluded or dropped; the source still drains when the rest
  of the queue is empty. Applied after `prioritize_queue`, so yield
  outranks registry-topic priority for these sources; `prioritize_queue`
  itself and its tests are unchanged.
- **Not decided:** whether `bundestag_dip` should be attributed at all
  stays a maintainer/product call (as in A48).

### A50. Attribution queue scan window raised 500 → 5000

- **Context:** `_target_ids` reads `max(limit, _QUEUE_SCAN_FLOOR)` rows
  from `attribution_queue` before reordering. The live backlog grew past
  ~500 (issue #49), so registry-topic studies beyond row 500 were invisible
  to `prioritize_queue` / `demote_low_yield_sources`.
- **Decision:** floor is now 5000 (rows are small; one query per run).
  No ordering logic changed.

### A51. Attribution queue: try studies with '%' claims first (#196)

- **Context:** 2026-10-13 yield 1/40 with backlog 497. A triple needs a
  percentage; studies whose regex claims hold no `%` unit claim rarely
  produce one but still consume batch slots.
- **Decision:** migration 0012 appends `pct_claims` to `attribution_queue`;
  `attribute.py::demote_no_percent_studies` stable-partitions
  `pct_claims == 0` rows behind the rest in `_target_ids` (inside the
  A49 low-yield-source demotion). Nothing is excluded.
- **Not done:** the workflow's `--limit 40` / cadence lives in
  `.github/` and stays a maintainer change (see ROADMAP).

### A52. EconStor (ZBW) OAI-PMH source (#205)

- **Context:** EconStor hosts open-access economics working papers
  (steuern, rente, wohnen). Its OAI endpoint serves `oai_dc` like SSOAR.
- **Licence check:** `Identify` at https://www.econstor.eu/oai/request
  (2026-10-26) declares metadata under CC0 1.0, so metadata reuse is
  permitted and the connector stays.
- **Decision:** `discovery/econstor.py::EconStorSource` subclasses
  `SSOARSource` (only `source_id` and base URL differ); `run --source
  econstor` uses the same incremental `from=` window. Added to
  `CATALOG_SOURCE_IDS` so `status` lists it (never-run until crawled).
- **Not done:** adding it to the scheduled crawl lives in `.github/` and
  needs a maintainer change.

## Decisions log conventions

- New decisions get the next `A<N>` id and append at the bottom of "Accepted".
- When superseding, link the old id and explain why.
- Open questions get the next `Q<N>` id. When answered, move to "Accepted"
  with the resolution and date.

## leipzig_kbu: subclass of GovDataSource with licence allowlist (#232)
Leipzig's portal is plain CKAN, so `LeipzigKBUSource` subclasses `GovDataSource` (overriding only source_id, dataset URL base, fetch_source label) instead of duplicating the pager/parser. Datasets whose `license_id` is not on an open-licence allowlist are skipped with a warning (the "check the licence on each dataset" criterion). Only the resource listing is landed; respondent-level CSVs are never downloaded. Dresden is deferred (licence unchecked).

## dortmund_bb: second CKAN subclass, organisation + licence gates (#260)
`DortmundBBSource` mirrors `leipzig_kbu` (subclass of `GovDataSource`, listing only, no resource download) pointed at opendata.ruhr. opendata.ruhr is a multi-city portal and spells DL-DE Zero 2.0 as `dl-zero-de/2.0`, so besides the licence allowlist (extended with that spelling) records must belong to the `dortmund` organisation. On-topic check: the datasets are the annual Bürger*innenbefragung zum wirkungsorientierten Haushalt 2013–2020 (municipal budget priorities). Row-level data is not ingested.
