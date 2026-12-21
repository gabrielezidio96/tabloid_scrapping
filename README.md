# tabloid_scrapping

Prefect deployments for the tabloid spiders. The first flow runs the
Tenda Atacado Scrapy spider; the repository is structured so more flows can be
added under `flows/` and registered from the same `prefect.yaml`.

## Layout

- `flows/tenda.py` — `tenda-crawl` flow; runs `scrapy crawl tenda` and writes a
  JSON Lines feed to `$TABLOID_DATA_DIR/tenda/<flow-run-id>.jsonl`.
- `prefect.yaml` — deployment `tenda-daily`, scheduled `0 7 * * *` in
  `America/Sao_Paulo`, on the existing `local-pool` process work pool.
- `src/tabloid_scraping/` — minimal Scrapy package (spider, items, settings)
  copied from `tabloid-scrapping-dagster`.
- `Dockerfile` / `docker-compose.yml` — image and Dokploy Compose stack.

## Local validation

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export TABLOID_DATA_DIR=./data
python -c "from flows.tenda import tenda_crawl; print(tenda_crawl())"
```

To validate deployment registration against the homelab server:

```bash
export PREFECT_API_URL=http://homelab-prefect-0b3365-100-79-8-86.sslip.io/api
prefect deploy --all
```

## Pull steps

The homelab worker is a process worker running the stock `prefecthq/prefect`
image. Before each run it clones this repository into a temporary directory,
changes into it, and installs `requirements.txt`, so any worker polling
`local-pool` can execute the flow without a custom image.

## Dokploy

The `homelab-tabloid-prefect` Compose service in the `homelab` project is built
from this repository with auto-deploy on push to `main`. It:

1. runs `prefect deploy --all` to register/update deployments, then
2. starts `prefect worker start --pool local-pool` against the Prefect server
   from `homelab-prefect-boyuea`.

Set `PREFECT_API_URL` in Dokploy's environment UI if the default public URL is
not reachable from the server. No ports need to be exposed.

The Dokploy service is linked to this repository with auto-deploy enabled on
pushes to `main`; each deployment rebuilds the image, re-registers the
deployments and restarts the worker.
