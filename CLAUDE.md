## Commands

```bash
uv sync                        # install deps (incl. dev)
uv run pytest -q               # offline tests
uv run ruff check app tests    # lint
uvicorn app.main:app --reload  # serve locally (set HINDSIGHT_GATE_UPSTREAM)
```

## Architecture

```
app/
  main.py       — FastAPI app + routes (entrypoint: app.main:app); lifespan wiring
  config.py     — GateConfig dataclass + load_config()
  proxy.py      — transparent reverse-proxy forwarder
  reducer.py    — pure coalescing logic (replace supersedes; appends merge)
  queue.py      — SQLite/WAL durable coalescing queue (+ migrate, recover_inflight)
  scheduler.py  — window scheduler + single drain worker (submit + poll);
                  Hindsight ops contract in _parse_operation_status
  metrics.py    — hand-rolled Prometheus text renderer
```

## Tests

Offline pytest under `tests/` (stdlib + pytest; no async plugin — tests wrap
`asyncio.run`). Run from the repo root: `uv run pytest -q`.

## Gotchas

- **Every PR must bump** `pyproject.toml` `[project].version` **and** re-run
  `uv lock`, or the `version-check` workflow fails the PR.
- **Single worker only** — never `--workers`. One event loop, one SQLite file.
- Release (docker build + push + git tag) fires automatically on merge to `main`.
- No secrets: internal + unauthenticated; the compose service loads no `env_file`.
