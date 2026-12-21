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

## Dokploy (`homelab-prefect-boyuea`)

The Prefect server, deployment registration and worker run as processes in this
same app. No image is built from this repository and no ports are exposed by
the worker.

1. Add `PREFECT_API_URL` and `TABLOID_DATA_DIR` in Dokploy. Bind-mount a host
   path at `TABLOID_DATA_DIR` if feeds must survive container recreation.
2. Install the project dependencies in the app's build step with
   `pip install -r requirements.txt`, and make sure the `git` CLI is available
   (`git_clone` needs it).
3. Run the standard CLI commands from the app's start command, after the server
   is up — for example:

   ```bash
   until curl -fsS http://127.0.0.1:4200/health >/dev/null; do sleep 1; done
   cd /path/to/this/checkout
   prefect deploy --all --no-prompt && prefect worker start --pool local-pool
   ```

   Add `&` to the deploy/worker line if Dokploy expects the existing Prefect
   server command to remain the foreground process. Only `prefect deploy --all`
   needs `prefect.yaml` locally; the worker fetches flow code from GitHub when
   a run starts.

The worker can later be moved to a different server without changing the
project: it only needs Python, `prefect[github]`, `git`, `PREFECT_API_URL` and
the credentials block on the server.
