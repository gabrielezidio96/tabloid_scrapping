# tabloid_scrapping

Prefect deployments for the tabloid spiders. The flows run the Tenda Atacado
and Spani Atacadista Scrapy spiders; the repository is structured so more flows
can be added under `flows/` and registered from the same `prefect.yaml`.

There is no Docker image or Compose stack. Deployment registration and the
worker are plain `prefect` CLI commands run inside the
`homelab-prefect-boyuea` Dokploy app. Flow code is pulled from this private
GitHub repository at run time with `prefect-github`, so the worker needs no
local checkout of the code.

## Layout

- `flows/crawl.py` — generic `tabloid-crawl` flow parameterized by `spider`
  (and optional `s3_prefix`); runs `scrapy crawl <spider>`, writes a JSON Lines
  feed to `$TABLOID_DATA_DIR/<spider>/<flow-run-id>.jsonl`, uploads it to S3,
  and publishes a summary artifact plus a preview table artifact.
- `flows/_common.py` — shared crawl, S3 upload, artifact, and preview helpers.
- `prefect.yaml` — a single `tabloid-daily` deployment pointing at
  `flows/crawl.py:crawl` in `America/Sao_Paulo` on the existing `local-pool`
  process work pool. Its schedules pass different parameters: `spider: tenda`
  at `0 7 * * *` and `spider: spani` at `30 7 * * *`. Ad-hoc runs use
  `prefect deployment run 'tabloid-daily' --param spider=<name>`. A new
  spider only needs a new schedule entry or an ad-hoc run.
- `src/tabloid_scraping/` — minimal Scrapy package (spiders, items, settings).
- `pyproject.toml` / `uv.lock` — uv-managed dependencies.

## Local validation

```bash
uv sync
export TABLOID_DATA_DIR=./data
uv run python -c "from flows.crawl import crawl; print(crawl('tenda'))"
uv run python -c "from flows.crawl import crawl; print(crawl('spani'))"
```

`uv sync` creates `.venv` and installs the pinned dependencies from `uv.lock`.

The flow uploads to S3, so local runs need the `tabloid-s3-bucket` block (or a
`TABLOID_S3_BLOCK` override) to be reachable from the local Prefect API.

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

## Artifacts

Each run publishes two artifacts to the Prefect UI, keyed by spider name:

- `<spider>-extraction-summary` — markdown summary with item count, local path,
  and the `s3://` URI of the uploaded feed.
- `<spider>-extraction-preview` — table with the first 20 extracted items,
  showing dates, title, store, city, state, page count, and page media kinds
  (e.g. `2 images`, `1 pdf`, `1 image + 1 pdf`).

Every item stores its flyer as an ordered `pages` list of
`{"order", "kind", "url"}` entries, where `kind` is `image` or `pdf`, so a
flyer can be a single image, multiple images, a PDF, or a mix.

The full JSON Lines feed stays in S3 rather than in a Prefect artifact, since
artifacts are stored in the Prefect database and are meant for small previews
and metadata.

## Pull steps

`prefect.yaml` uses `prefect.deployments.steps.git_clone` with the
`tabloid-github-credentials` block, followed by `set_working_directory`.
Dependencies are declared in `pyproject.toml` and pinned in `uv.lock`; Prefect's
process worker launches the entrypoint with `uv run` when
`PREFECT_RUNNER_AUTO_INSTALL_DEPENDENCIES=true` is set in the worker
environment. The worker must have the `git` CLI and `uv` installed; the old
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

1. Add `PREFECT_API_URL`, `TABLOID_DATA_DIR`, and
   `PREFECT_RUNNER_AUTO_INSTALL_DEPENDENCIES=true` in Dokploy. Bind-mount a host
   path at `TABLOID_DATA_DIR` if feeds must survive container recreation.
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
project: it only needs Python, `uv`, `prefect[github]`, `git`,
`PREFECT_API_URL`, `PREFECT_RUNNER_AUTO_INSTALL_DEPENDENCIES=true`, and the
credentials block on the server.
