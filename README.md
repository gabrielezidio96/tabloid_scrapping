# tabloid_scrapping

Prefect deployments for the tabloid spiders. The flows run the Tenda Atacado
and Spani Atacadista Scrapy spiders, upload each raw JSON Lines feed to S3,
transform the feed and upsert states, cities, stores, store locations, flyers,
and flyer/store links into Supabase, and extract unique flyer pages with an AI
vision model into product posts and price rows. The repository is structured
so more flows can be added under `flows/` and registered from the same
`prefect.yaml`.

Flyer `pages` are intentionally not loaded into Supabase. The raw feed in S3
keeps them, and each flyer records the S3 key of the latest feed it appeared in.
The AI extraction flow reads the newest feed (or an explicit `feed_key`) from
S3, deduplicates shared flyers and identical pages before calling the model,
and stores the resulting posts and prices in Supabase.

There is no Docker image or Compose stack. Deployment registration and the
worker are plain `prefect` CLI commands run inside the
`homelab-prefect-boyuea` Dokploy app. Flow code is pulled from this private
GitHub repository at run time with `prefect-github`, so the worker needs no
local checkout of the code.

## Layout

- `flows/crawl.py` — generic `tabloid-crawl` flow parameterized by `spider`
  (and optional `s3_prefix`, `load_to_supabase=True`); runs
  `scrapy crawl <spider>`, writes a JSON Lines feed to
  `$TABLOID_DATA_DIR/<spider>/<flow-run-id>.jsonl`, uploads it to S3, loads the
  feed into Supabase, and publishes summary, preview, and load artifacts.
- `flows/load.py` — `tabloid-load` flow that loads the newest non-empty `.jsonl`
  feed under a spider's S3 prefix, or an explicit `feed_key`, without
  re-crawling. Used for manual reruns and backfills.
- `flows/_candidates.py` — collapses feed items into unique shared-flyer
  extraction candidates and flags conflicting page sets under one flyer key.
- `flows/_media.py` — downloads page media, rasterizes multi-page PDFs, resizes
  and normalizes images, and computes deterministic pixel content hashes.
- `flows/_ai.py` — Prefect Variable/Secret resolution and the Ollama cloud
  `/api/chat` JSON client with transient-error retries.
- `flows/_extraction.py` — extraction prompt, JSON Schema, price/package
  parsing, response validation, and the model-backed page extractor.
- `flows/_extraction_store.py` — typed PostgREST access for page caches,
  applied-flyer tracking, and the atomic post-application RPC payload.
- `flows/_extract_engine.py` — cache-aware orchestration: unique flyers,
  page reuse, per-flyer failure isolation, and transactional application.
- `flows/extract.py` — `tabloid-extract` Prefect flow, scheduled after the
  crawls; processes the newest feed or an explicit `feed_key`.
- `flows/_transform.py` — pure transform from scraped items to `states`,
  `cities`, `stores`, `store_locations`, `flyers`, and `flyer_stores` rows.
  Deterministic keys, date/type normalization, `pages` never copied,
  skipped-item reporting.
- `flows/_supabase.py` — PostgREST select/upsert/RPC helpers over `httpx` and
  credentials loading from the `secret_key`.
- `flows/_ingest.py` — shared transform/upsert tasks and load artifacts.
- `flows/_common.py` — shared crawl, S3 upload, artifact, and preview helpers.
- `prefect.yaml` — the `tabloid-daily` deployment pointing at
  `flows/crawl.py:crawl` in `America/Sao_Paulo` on the existing `local-pool`
  process work pool. Its schedules pass different parameters: `spider: tenda`
  at `0 7 * * *` and `spider: spani` at `30 7 * * *`. Ad-hoc runs use
  `prefect deployment run 'tabloid-daily' --param spider=<name>`. A new
  spider only needs a new schedule entry or an ad-hoc run. The `tabloid-load`
  deployment exposes `flows/load.py:load` for the same spider names without a
  schedule. The `tabloid-extract` deployment points at
  `flows/extract.py:extract` and runs at `0 8 * * *` (Tenda) and `30 8 * * *`
  (Spani), after the crawl schedules.
- `supabase/migrations/` — initial schema (tables, constraints, indexes, RLS),
  follow-up migrations for legacy inline store locations, seen timestamps,
  split store hours/service flags, and AI-extracted posts, price rows, page
  extraction cache, flyer extraction state, and the atomic
  `apply_flyer_extraction` RPC.
- `src/tabloid_scraping/` — minimal Scrapy package (spiders, items, settings).
- `tests/` — pytest coverage for the transform, Supabase row mapping/upserts,
  feed-key helpers, flyer candidate deduplication, media/PDF normalization,
  AI response validation and adapters, cache behavior, and the extraction
  engine.
- `pyproject.toml` / `uv.lock` — uv-managed dependencies (`httpx` for
  PostgREST/model requests, `Pillow` for image normalization, `pypdfium2` for
  PDF rasterization, dev `pytest`).

## Local validation

```bash
uv sync
uv run pytest
export TABLOID_DATA_DIR=./data
uv run python -c "from flows.crawl import crawl; print(crawl('tenda', load_to_supabase=False))"
uv run python -c "from flows.crawl import crawl; print(crawl('spani', load_to_supabase=False))"
```

`uv sync` creates `.venv` and installs the pinned dependencies from `uv.lock`.

The flow uploads to S3, so local runs need the `tabloid-s3-bucket` block (or a
`TABLOID_S3_BLOCK` override) to be reachable from the local Prefect API. Omit
`load_to_supabase=False` to also upsert into Supabase; that additionally needs
the `tabloid-supabase` secret block described below.

## One-time setup: GitHub credentials block

The deployment's pull step references a `GitHubCredentials` block. Create it
once on the Prefect server before running `prefect deploy --all`:

```bash
uv sync
uv run prefect block register -m prefect_github
uv run prefect block create github-credentials
```

Open the URL printed by the last command, name the block
`tabloid-github-credentials`, and paste a token with read access to this
private repository. This is done in the Prefect UI; the token is never stored
in this repo.

## One-time setup: S3 bucket block

The flow uploads each feed to S3 through a Prefect `S3Bucket` block. Register
the AWS blocks and create the bucket block once:

```bash
uv run prefect block register -m prefect_aws
uv run prefect block create aws-credentials
uv run prefect block create s3-bucket
```

Create the credentials block with access to the target bucket, then create an
`S3Bucket` block named `tabloid-s3-bucket` that references it. The block name
can be overridden with `TABLOID_S3_BLOCK`; the key prefix defaults to the
spider name and can be overridden per run with the `s3_prefix` flow parameter.
The uploaded key is `<prefix>/<flow-run-id>.jsonl`.

## One-time setup: Supabase schema and secret block

Apply the SQL files in `supabase/migrations/` in order to the Supabase project
(for example with `supabase db push`, or paste them into the SQL editor). The
initial migration creates the normalized schema below. The follow-up
`20261223000001_split_store_locations.sql` backfills `cities` and
`store_locations` from legacy inline address columns on `stores` and then drops
those columns (a no-op on fresh databases),
`20261223000002_drop_seen_timestamps.sql` removes any legacy first/last seen
tracking columns, and `20261223000003_store_hours_and_drop_flags.sql` adds the
split opening/closing timestamp columns, backfills parseable existing hours,
and drops the old hours text columns plus `is_closed`, `has_delivery`, and
`has_pickup`. `20261225000000_ai_extraction_posts.sql` adds the posts, prices,
page cache, flyer extraction state, and the transactional
`apply_flyer_extraction` function used by the AI flow.
`20261226000000_posts_created_by_user.sql` adds `users` with a seeded `AI`
user, adds the required `posts.created_by` author reference (backfilling
existing posts to `AI`), and updates the RPC so every extracted post is
attributed to `AI`.

The schema includes:

- `states` — the 27 Brazilian state codes and names, seeded by the migration.
  Store/scraper state abbreviations are normalized to these codes.
- `cities` — one row per `(state_code, normalized_name)` shared across sources,
  with a display `name` and an accent/case/whitespace-normalized lookup key.
- `stores` — one row per physical store per source (`source`, `source_key`
  unique), with contact details and opening/closing `timestamp` columns for
  weekday, Saturday, Sunday, and holiday hours. Service flags are not stored,
  and address columns are not stored here.
- `store_locations` — one current location per store (`store_id` unique FK),
  with address lines, number, district, zip code, latitude, longitude,
  `city_id` and `state_code` references. A later load overwrites an existing
  address when the store's location changes.
- `flyers` — one row per shared flyer campaign (`source`, `source_key` unique,
  nullable `external_id`, `title`, `start_date`, `end_date`,
  `source_feed_key`). No page URLs are stored.
- `flyer_stores` — composite-PK join table recording which stores carry which
  flyer.
- `users` — post authors (`name` unique, `is_ai` flag with at most one AI user),
  seeded with the `AI` author used by the extraction flow.
- `posts` — one extracted product offer card per shared flyer (`flyer_id`,
  `created_by` user reference required, page and position, title, optional
  brand, pack size/parsed quantity/unit, offer-specific validity and conditions,
  and the visible evidence snippet). Posts never reference a store. AI-extracted
  posts are always attributed to the seeded `AI` user.
- `post_prices` — every displayed price tier for a post, with the printed
  label, normalized kind (`regular`, `promotional`, `card`, `app`, `other`, or
  `unknown`), integer `amount_cents`, currency (`BRL`), price basis (`each`,
  `kg`, `g`, `l`, `ml`, `un`, or `other`), optional conditions, and the raw
  price text. A card with three displayed prices produces three rows.
- `ai_page_extractions` — successful page-extraction cache keyed by
  `(page_hash, extractor_version)`, storing normalized results, raw model
  response, usage metadata, provider/model/prompt/schema versions.
- `flyer_extractions` — the extractor version and ordered content hash of the
  posts currently applied to each flyer. This lets unchanged flyers skip the
  model and lets a model change reprocess current flyers once.
- `apply_flyer_extraction(jsonb)` — replaces a flyer's posts/prices (attributed
  to the `AI` user) and updates `flyer_extractions` in one transaction. A
  failure rolls the entire replacement back, preserving the previously applied
  posts.

RLS is enabled on all eleven tables with no public policies; writes use a Supabase
secret API key (`sb_secret_...`, or a legacy `service_role` JWT), which bypasses
RLS. The RPC's execute privilege is granted to `service_role` only.

Create a Prefect Secret block named `tabloid-supabase` (override with
`TABLOID_SUPABASE_BLOCK`) holding the project URL and secret key:

```bash
uv run prefect block create secret
```

Set the block value to an object such as
`{"url": "https://<project-ref>.supabase.co", "secret_key": "<sb_secret_key>"}`.
`secret_key` accepts either the new `sb_secret_...` key or a legacy
`service_role` JWT; the field aliases `service_role_key`, `key`, and
`SUPABASE_SERVICE_ROLE_KEY` are also read. New secret keys are sent on the
`apikey` header only (per Supabase's API key docs); legacy JWT keys also get
`Authorization: Bearer`. Keep the key only in the Prefect block, never in this
repo.

## One-time setup: AI model and Ollama secret

The extraction model is read at run time from the Prefect Variable
`tabloid-ai-model` (override the name with `TABLOID_AI_MODEL_VARIABLE`). Create
or update it once on the Prefect server:

```bash
uv run prefect variable set tabloid-ai-model 'mimo-v2.6-flash:cloud' --overwrite
```

Change the Variable to switch models for future runs. A run can also override
it with `--param model=<model>`. Resolution order is explicit flow parameter,
then Prefect Variable, then `TABLOID_AI_MODEL`, then the code default
`mimo-v2.6-flash:cloud`.

Create a Prefect Secret block named `tabloid-ollama-cloud` (override with
`TABLOID_OLLAMA_SECRET_BLOCK`) holding the Ollama cloud API key:

```json
{"api_key": "<ollama-api-key>"}
```

The optional `base_url` field defaults to `https://ollama.com`; the flow calls
`/api/chat` with the image and JSON Schema. API keys are sent as a Bearer token
and are never stored in Variables or this repository. Use `base_url` for a
local Ollama server only if it accepts the same API.

Before enabling a schedule for a new model, run one manual extraction with a
small feed or set `limit=1`, then inspect the Prefect artifacts and Supabase
rows. The model must accept images and structured JSON output.

## Transform and load behavior

- Both `tabloid-crawl` (after the S3 upload) and `tabloid-load` use
  `flows/_transform.py` and `flows/_ingest.py`. Every crawl run loads
  automatically; pass `load_to_supabase=False` to skip. A failed load fails
  the crawl run only after the raw feed is already in S3; reload it with
  `tabloid-load`.
- Rows are deduplicated within the feed and upserted idempotently in dependency
  order: `states` on `code`, `cities` on `(state_code, normalized_name)`,
  `stores` on `(source, source_key)`, `store_locations` on `store_id`,
  `flyers` on `(source, source_key)`, and `flyer_stores` on
  `(flyer_id, store_id)`. The flyer's `source_feed_key` is refreshed on every
  sighting.
- Keys: stores prefer `code:<code>`, then `slug:<slug>`, then
  `hash:<sha256 of name/address>`; flyers use `id:<external_id>` when the
  source provides one (Tenda flyer id), otherwise
  `hash:<sha256 of source/title/start_date/end_date>`. Spani dates are
  normalized to the local date (no UTC shift).
- Store hours are split into opening/closing `timestamp` columns for each of
  `hours_week`, `hours_saturday`, `hours_sunday`, and `hours_holiday`. Scraped
  values are local wall-clock ranges (`07:00-22:00` or `07:00 - 22:00`); they
  are anchored to the fixed sentinel date `1970-01-01` and sent as
  `YYYY-MM-DD HH:MM:SS`. Empty or non-single-range values become null and the
  store still loads. `is_closed`, `has_delivery`, and `has_pickup` stay in the
  raw S3 feeds but are not loaded into Supabase.
- Locations are split from stores: each valid store gets one `store_locations`
  row with its address fields and coordinates. States are uppercased 2-letter
  codes; city names are matched by an accent-stripped, casefolded, whitespace-
  collapsed key. A city row is only created when both state and city are
  present. Stores without an address still get an empty location row, matching
  the previous overwrite behavior.
- `pages` is stripped: no page/media column or URL is sent directly to
  Supabase during load. The raw JSONL in S3 keeps `pages`, and
  `flyers.source_feed_key` records the latest feed where each flyer was seen.
  `tabloid-extract` reads the newest feed for the spider (or an explicit
  `feed_key`) to find those pages.
- The Tenda spider now captures the flyer `id` (`external_id`), flyer `name`
  (`title`), and branch `code`. Feeds produced before that change lack the id
  and fall back to hash keys, so they will not reconcile with new id-keyed
  rows; backfill only feeds created after the spider update. Spani has no
  stable flyer id in its page data and always uses hash keys.
- Skipped items are counted and listed with line numbers and reasons in the
  load artifact. A malformed JSON line fails the transform.

Run a load manually (newest non-empty feed per spider, or a specific S3 key):

```bash
prefect deployment run 'tabloid-load' --param spider=tenda
prefect deployment run 'tabloid-load' --param spider=spani --param feed_key=spani/<crawl-run-id>.jsonl
```

## AI extraction behavior

`tabloid-extract` runs independently after the daily crawls. It reads the
newest non-empty feed for the spider (or an explicit `feed_key`), so a failed
AI run never fails the crawl or load.

1. **Unique flyer before AI.** Feed items are grouped by the shared flyer key
   from the loader. The same flyer appearing for 20 branches is one candidate;
   store location is never sent to the model. If one flyer key carries two
   different page sets, the flyer is skipped and reported instead of guessing.
2. **Media normalization.** Each page URL is downloaded with size and page
   limits. Images are EXIF-transposed, alpha-composited on white, converted to
   RGB, downscaled to a 2000px longest edge and JPEG-encoded. PDFs are rendered
   with pypdfium2 at up to 4x / 2000px per page. Every rendered page is hashed
   from its normalized RGB pixels, not from the URL or compressed file bytes.
3. **Page cache before AI.** For each unique page hash plus extractor version
   (`provider:model:prompt-N:schema-N`), `ai_page_extractions` is checked
   before calling the model. A cache hit is reused across flyers, pages, and
   later feeds. Successful pages are cached immediately, so a retry after a
   failed second page only sends the missing page. Exact hashing is deliberate:
   a recompressed or edited flyer is treated as new rather than risk reusing a
   different price.
4. **Current flyer check.** A flyer is skipped without AI when its ordered
   content hash and extractor version already match `flyer_extractions`.
   Changing the model Variable changes the extractor version, so current
   flyers are processed once with the new model and their posts are replaced.
   Switching back to a model can reuse that model's prior page cache.
5. **One call per unique page.** Each rendered page is sent as one Ollama
   `/api/chat` request with the JSON Schema. The prompt requires one offer per
   product card, every displayed price as a separate entry, exact labels,
   printed pack/validity/conditions/evidence, and no arithmetic or guessing.
   Invalid JSON gets bounded parse retries; transport retries only cover
   timeouts, 429, and 5xx.
6. **Validate and normalize in code.** Prices are parsed from printed text into
   integer centavos (for example `16,49` -> `1649`); package quantity/unit is
   parsed from a clear trailing unit when possible; raw size text is retained.
   Invalid price strings are reported as warnings and skipped. An offer with no
   valid price is skipped.
7. **Atomic replacement.** All pages for a flyer must succeed before
   `apply_flyer_extraction` replaces that flyer's posts and prices and updates
   `flyer_extractions` in one database transaction. If any page fails, the
   previous posts remain active and the partial page results stay cached.

A flyer with zero parsed offers completes with zero posts (for example a
cover-only flyer), replacing any posts previously applied to that flyer.
Per-page/prompt/schema changes should bump the version constants in
`flows/_extraction.py` so caches are not reused across an incompatible recipe.

Manual runs and backfills:

```bash
# newest feed, current model
prefect deployment run 'tabloid-extract' --param spider=tenda

# specific feed, override the model for this run
prefect deployment run 'tabloid-extract' \
  --param spider=spani \
  --param feed_key=spani/<crawl-run-id>.jsonl \
  --param model=mimo-v2.6-flash:cloud

# ignore applied-flyer and page caches and re-extract; include expired flyers
prefect deployment run 'tabloid-extract' \
  --param spider=tenda \
  --param force=true \
  --param include_expired=true

# process only the first current flyer, useful for a new-model smoke test
prefect deployment run 'tabloid-extract' --param spider=tenda --param limit=1
```

Only non-expired flyers are processed by default (using the flyer's date in
`America/Sao_Paulo`). `force=true` bypasses both the current-flyer check and
the page cache for the selected extractor version; use it deliberately because
it sends those pages to the model again.

## Artifacts

Each crawl run publishes two artifacts, and each load publishes a load
summary, all keyed by spider name:

- `<spider>-extraction-summary` — markdown summary with item count, local path,
  the `s3://` URI of the uploaded feed, and Supabase load counts (states,
  cities, stores, store locations, flyers, links, or that the load was skipped).
- `<spider>-extraction-preview` — table with the first 20 extracted items,
  showing dates, title, store, city, state, page count, and page media kinds
  (e.g. `2 images`, `1 pdf`, `1 image + 1 pdf`).
- `<spider>-load-summary` — markdown summary of the feed key, items read and
  skipped, and states/cities/stores/store locations/flyers/links upserted into
  Supabase.
- `<spider>-ai-extraction-summary` — model/extractor version, unique flyer
  candidates, flyers selected/applied/already current/failed, unique pages,
  cache hits, pages sent/failed, posts and prices saved, warnings, skipped
  flyers, and failures.
- `<spider>-ai-extraction-preview` — table of up to 20 applied offers with
  flyer key, page, title, size, and every extracted price/label/basis.

Every item stores its flyer as an ordered `pages` list of
`{"order", "kind", "url"}` entries, where `kind` is `image` or `pdf`, so a
flyer can be a single image, multiple images, a PDF, or a mix.

The full JSON Lines feed stays in S3 rather than in a Prefect artifact, since
artifacts are stored in the Prefect database and are meant for small previews
and metadata.

## Pull steps

`prefect.yaml` uses `prefect.deployments.steps.git_clone` with the
`tabloid-github-credentials` block, followed by `set_working_directory`.
Dependencies are declared in `pyproject.toml` and pinned in `uv.lock`; each
deployment sets `PREFECT_RUNNER_AUTO_INSTALL_DEPENDENCIES=true` through its
`work_pool.job_variables.env`, so Prefect's process worker launches the
entrypoint with `uv run` and installs the locked dependencies before importing
the flow. The worker must have `uv` and the `git` CLI on `PATH`; the old
urllib-based archive pull only existed for the stock image that lacked git.

## Deployment registration

Deployments are registered manually from a machine that can reach the Prefect
API (for example over Tailscale). After changing `prefect.yaml`, `flows/`,
`src/`, `pyproject.toml` or `uv.lock`, run:

```bash
uv sync --locked
PREFECT_API_URL=http://homelab-prefect-0b3365-100-79-8-86.sslip.io/api \
  uv run --no-sync prefect deploy --all --no-prompt
```

Set `PREFECT_API_KEY` as well if the server requires authentication. Pull steps
are stored on the server at deploy time, so a flow run keeps using the old pull
steps until the deployment is re-registered. Because the pull step clones
`main`, commit and push flow/spider changes before triggering a run so the
worker sees the new code.

## Dokploy (`homelab-prefect-boyuea`)

The Prefect server and a worker run as processes in this app. The worker needs
no checkout of this repository and no Compose file: flow code is pulled from
GitHub when a run starts.

1. Add `PREFECT_API_URL` and `TABLOID_DATA_DIR` in Dokploy. Bind-mount a host
   path at `TABLOID_DATA_DIR` if feeds must survive container recreation. The
   deployments set `PREFECT_RUNNER_AUTO_INSTALL_DEPENDENCIES=true` themselves
   through work-pool job variables.
2. Install `uv`, the `git` CLI, and `prefect[github]` in the app runtime (for
   example with `uv tool install 'prefect[github]==3.9.8'`); the `git_clone`
   pull step needs `git`, and flow runs need `uv` on `PATH` to install
   dependencies from `uv.lock`.
3. Run `prefect worker start --pool local-pool` alongside the existing Prefect
   server process, for example:

   ```bash
   prefect worker start --pool local-pool &
   exec prefect server start ...
   ```

The worker can later be moved to a different server without changing the
project: it only needs Python, `uv`, `prefect[github]`, `git`, and
`PREFECT_API_URL`, with the credentials blocks on the server.
