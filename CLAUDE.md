# klunkar

## Project Summary
Telegram bot that texts subscribers the top 10 wines from Systembolaget's upcoming *tillfälliga sortiment* release (with previous/next buttons to page through the rest). Each subscriber picks which source ranks their list — currently Munskänkarna (default), Vivino, or Vinbanken — sent the day before each release (and again when a late-publishing source like Munskänkarna lands).

One Python package, one CLI (`klunkar`), **two processes** running from the same codebase:

- **`klunkar bot`** — long-running Telegram **long polling** (not webhooks). Handles `/start`, `/stop`, `/budget`, `/source`, `/value`, `/winetype`, `/country`, `/clear`, `/next`, `/recent`, `/old`, `/releases`, `/settings`, `/help`.
- **`klunkar check-release`** — one-shot, run daily by cron. Prefetches all SB wines for upcoming releases, runs every enricher, fans out to subscribers (per-`(release_date, chat_id)` dedup), then **back-fills enrichment + retroactive notifications for recent past releases** within `BACKFILL_WINDOW_DAYS` (default 14). This catches Munskänkarna-ranked subscribers who were skipped pre-release because Munskänkarna's review page hadn't published yet — once it lands, the next cron tick enriches the past release and sends the message.

All commands read exclusively from the DB. Only `check-release` and `enrich` make external HTTP requests.

## Architecture

The Systembolaget product list is the **spine**. Every release wine is persisted independent of any external lookup. **Enrichers** (one per data source) attach per-source payloads (Vivino score, Munskänkarna review, …) to wines via the `wine_enrichments` table, keyed by `(release_date, sb_product_number, source)` with JSONB payloads.

Ranking is a **query-time projection** keyed on a single source per query — no score merging across sources. Each subscriber stores their preferred `rank_source`.

Per-source logic — payload schema, scraping, scoring, Telegram-row rendering — lives entirely in `klunkar/sources/<name>.py`. Adding a source is:

1. New file `klunkar/sources/<name>.py` containing a `<Name>Payload(BaseSourcePayload)` and `<Name>Enricher(Enricher)` (with `enrich_release`, `score`, `render_row`; optionally `prepare_context` for release-level context like Vivino's global mean).
2. One line added to the `Source` StrEnum in `models.py`.
3. One line added to the `ENRICHERS` tuple in `klunkar/sources/__init__.py`.

`ranking.py` and `release.py` are source-agnostic dispatchers — they iterate `ENRICHERS` and never branch on `Source`. The `value_filter` feature on subscribers is the one exception (intentionally Munskänkarna-specific).

## Project Structure

```
klunkar/
  cli.py             # typer entrypoints (migrate, check-release, enrich, preview, bot, subscribers)
  config.py          # env-based settings (incl. ENRICHMENT_REFRESH_HOURS)
  models.py          # pydantic: Wine, RankedWine, Source, BaseSourcePayload
  markdown.py        # MarkdownV2 escape helper (shared by release.py + enrichers)
  db.py              # Postgres schema + helpers (wines, wine_enrichments, enrichment_runs, …)
  ranking.py         # source-agnostic build_ranked_view; dispatches through ENRICHERS
  systembolaget.py   # release calendar + product fetch (the spine)
  vivino.py          # legacy Vivino client (lookup, slugify) — used by sources/vivino.py
  telegram.py        # low-level bot client
  bot.py             # long-polling loop + command handlers
  release.py         # prefetch_upcoming, check_and_notify, format_message
  sources/
    __init__.py      # ENRICHERS registry
    base.py          # Enricher base class + EnrichmentResult
    vivino.py        # VivinoPayload + VivinoEnricher (Bayesian-smoothed ranking)
    munskankarna.py  # MunskankarnaPayload + MunskankarnaEnricher (HTML scrape of vinlocus release page)
    vinbanken.py     # VinbankenPayload + VinbankenEnricher (hub scrape → per-release-per-type article pages)
tests/               # pytest; no DB integration (pure-function tests only)
```

## Database

Schema is recreated by `klunkar migrate` (idempotent). Key tables:
- `wines (release_date, sb_product_number, …)` — every SB wine in a release
- `wine_enrichments (release_date, sb_product_number, source, confidence, payload JSONB)` — per-source data
- `enrichment_runs (release_date, source, run_at, matched_count, total_count)` — for refresh policy
- `notified_subscribers (release_date, chat_id)` — per-(date, chat) send dedup; allows a Munskänkarna subscriber to be notified later when the source publishes
- `subscribers.rank_source` — which source's ranking the user wants
- `subscribers.value_filter TEXT[]` — Munskänkarna value-rating filter (e.g. `{fynd}`); NULL = all categories
- `subscribers.wine_type_filter TEXT[]` — wine-type filter using SB's `categoryLevel2` strings (e.g. `{Rött vin, Vitt vin}`); NULL = all types
- `subscribers.country_filter TEXT[]` — country filter using SB's `country` strings (e.g. `{Italien, Frankrike}`); NULL = all countries
- `subscribers.release_window INT` — list the N most recent launched releases together (0 = all); NULL = a single release (`last_preview_date`). Picking a single release clears it. Affects on-demand lists only, never notifications
- `wines.country` — added per-wine; NULL on rows fetched before this column existed (re-fetch via `klunkar refetch <date>` to populate)
- `subscribers.created_at` — used by `get_subscribers_to_notify_for` to gate retroactive sends to subscribers who were active at the original notification window (recent joiners get the welcome message instead)

## Tech stack
- Python 3.11+
- httpx — async HTTP client
- pydantic — used for **all internal data shapes** (Wine, Subscriber, source payloads,
  parse intermediates like SBProduct / VivinoMatch). All value models are frozen
  (`ConfigDict(frozen=True)`).
- `klunkar.models.Source` — `StrEnum` for source identifiers; preferred over
  bare strings everywhere. `StrEnum` preserves wire format, so DB rows stay plain text.

## Runtime: Railway

- **Service**: `klunkar bot` running continuously
- **Cron service**: `klunkar check-release` once per day
- **Managed Postgres** add-on, shared by both
- Secrets via Railway env vars

## Important Notes
- When the project structure changes (new files, directories, or significant reorganization), update this CLAUDE.md file to reflect the changes.
