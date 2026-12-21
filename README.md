# tabloid_scrapping

Prefect deployments for the tabloid spiders. The first flow runs the
Tenda Atacado Scrapy spider; the repository is structured so more flows can be
added under `flows/` and registered from the same `prefect.yaml`.

There is no Docker image or Compose stack. Deployment registration and the
worker are plain `prefect` CLI commands run inside the
`homelab-prefect-boyuea` Dokploy app. Flow code is pulled from this private
GitHub repository at run time with `prefect-github`, so the worker needs no
local checkout of the code.

## Layout

- `flows/tenda.py` — `tenda-crawl` flow; runs `scrapy crawl tenda` and writes a
  JSON Lines feed to `$TABLOID_DATA_DIR/tenda/<flow-run-id>.jsonl`.
- `prefect.yaml` — deployment `tenda-daily`, scheduled `0 7 * * *` in
  `America/Sao_Paulo`, on the existing `local-pool` process work pool.
- `src/tabloid_scraping/` — minimal Scrapy package (spider, items, settings).

## Local validation

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export TABLOID_DATA_DIR=./data
python -c "from flows.tenda import tenda_crawl; print(tenda_crawl())"
```

## One-time setup: GitHub credentials block

The deployment's pull step references a `GitHubCredentials` block. Create it
once on the Prefect server before running `prefect deploy --all`:

```bash
pip install -r requirements.txt
prefect block register -m prefect_github
prefect block create github-credentials
```

Open the URL printed by the last command, name the block
`tabloid-github-credentials`, and paste a token with read access to this
private repository. This is done in the Prefect UI; the token is never stored
in this repo.

## Pull steps

`prefect.yaml` uses `prefect.deployments.steps.git_clone` with the
`tabloid-github-credentials` block, followed by `set_working_directory` and
`pip_install_requirements`. The worker must have the `git` CLI installed; the
old urllib-based archive pull only existed for the stock image that lacked git.

## Deployment registration (GitHub Actions)

`.github/workflows/deploy.yml` runs `prefect deploy --all --no-prompt` on pushes
to `main` that touch `prefect.yaml`, `flows/`, `src/`, `requirements.txt` or the
workflow itself. It can also be triggered manually with `workflow_dispatch`.

Add these GitHub Actions secrets to the repository:

- `PREFECT_API_URL` — the homelab Prefect API, e.g.
  `http://homelab-prefect-0b3365-100-79-8-86.sslip.io/api`.
- `PREFECT_API_KEY` — only if the server requires authentication.

## Dokploy (`homelab-prefect-boyuea`)

The Prefect server and a worker run as processes in this app. The worker needs
no checkout of this repository and no Compose file: flow code is pulled from
GitHub when a run starts.

1. Add `PREFECT_API_URL` and `TABLOID_DATA_DIR` in Dokploy. Bind-mount a host
   path at `TABLOID_DATA_DIR` if feeds must survive container recreation.
2. Install `prefect[github]` and the `git` CLI in the app runtime (for example
   with `pip install -r requirements.txt` in the build step); the `git_clone`
   pull step needs both.
3. Run `prefect worker start --pool local-pool` alongside the existing Prefect
   server process, for example:

   ```bash
   prefect worker start --pool local-pool &
   exec prefect server start ...
   ```

The worker can later be moved to a different server without changing the
project: it only needs Python, `prefect[github]`, `git`, `PREFECT_API_URL` and
the credentials block on the server.
