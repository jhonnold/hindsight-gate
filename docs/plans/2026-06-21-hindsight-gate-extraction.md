---
source_type: plan
ingested: '2026-06-21'
synthesis: done
author: Claude Code
---
# Plan + execution: extract hindsight-gate into its own repo (ai-wiki-mcp protocol)

Extract the `hindsight-gate` service out of the `jhonnold/llm-server` monorepo (where
it was built locally by docker-compose `build:` under `mcp/hindsight-gate/`) into its
own standalone repo with its own tests, CI/CD, semver releasing, and a digest-pinned
image — mirroring the [[ai-wiki-mcp]] protocol ([[ai-wiki-mcp-publish-pipeline]] +
[[ai-wiki-mcp-image-release]]). Executed end-to-end 2026-06-21 (Jay + Claude).

## Decisions (confirmed with Jay)

- **Light toolchain.** Keep the flat `app/` package and the `uvicorn app.main:app`
  CMD verbatim (preserves the hard single-worker invariant). Add `pyproject.toml` +
  `uv.lock` + `ruff.toml`; CI uses `uv run ruff`/`uv run pytest` exactly like
  ai-wiki-mcp; **drop `requirements.txt`** (pyproject becomes the single dep source);
  single-stage uv Dockerfile. No `src/` rename, no console-script, no import churn.
- **Public on Gitea, nothing on GitHub.** Single `origin` remote; no mirror.
- **`config.yaml` + `data/` stay in llm-server** (it's the config source of truth for
  VM 215). The new repo bakes a default `config.yaml` into the image; llm-server keeps
  `mcp/hindsight-gate/config.yaml` (`:ro` bind-mount) + the gitignored `data/` queue dir.
- **Port unchanged** — app/Dockerfile stay on 8888 internally; llm-server keeps the
  `8889:8888` host mapping.
- **First release `0.1.0`.**

## Phase A — stand up jhonnold/hindsight-gate, publish 0.1.0

1. `tea repos create --name hindsight-gate` (public, empty — no `--private`, no
   `--init`; `--owner jhonnold` fails with `GetOrgByName` since jhonnold is a user, so
   it's omitted and defaults to the authed user). Cloned to `~/projects/hindsight-gate`;
   `origin` = `ssh://gitea@gitea.alpha.home.arpa:2222/jhonnold/hindsight-gate` only.
2. Moved source verbatim (8 `app/` modules, 3 `tests/`, `config.yaml`, `.env.example`).
3. Added `pyproject.toml` (v0.1.0, `[tool.uv] package = false` virtual project,
   deps from the old requirements.txt, dev = pytest + ruff), `uv.lock`, `ruff.toml`,
   single-stage uv `Dockerfile` (`uv sync --frozen --no-dev`, `PYTHONPATH=/app`,
   keeps the single-worker CMD + healthcheck), `.dockerignore`, `.gitignore`,
   `README.md` (the ported design doc), `CLAUDE.md`.
4. Added `.gitea/workflows/version-check.yaml` (verbatim from ai-wiki-mcp) +
   `ci.yaml` (copied; changed `ruff` to `app tests`, dropped the ripgrep step,
   `IMG=192.168.10.32:3000/jhonnold/hindsight-gate`).
5. **REGISTRY_TOKEN** Actions secret set by Jay (web UI) = his Gitea account password
   (a `write:package` PAT does not work — the known gotcha).
6. Bootstrap: agent staged the full `0.1.0` commit on `main`; **Jay pushed `main`
   manually** (agent `main` push is auto-denied; an empty repo can't take PRs until one
   commit exists). The push (incl. `version-check.yaml`, which is PR-only so it doesn't
   self-trip) fired `ci.yaml` → release → built + pushed `:0.1.0` + `:latest` + tagged
   `v0.1.0`.

## Phase B — cut llm-server over to the pinned image (PR #34)

- `docker-compose.yaml`: `build:` → `image:
  gitea.home.arpa/jhonnold/hindsight-gate:0.1.0@sha256:70019dce2f9abc22cb650859b7fae01f3c0e45435a316ffbddf3063ee22bdb72`.
- Removed the extracted source (`Dockerfile`, `requirements.txt`, `.env.example`,
  `app/`, `tests/`); kept `mcp/hindsight-gate/config.yaml` + the gitignored `data/`.
- README/DEPLOY: slimmed the deep design doc to a pointer to the new repo.
- `.codespellrc`: dropped the now-orphaned `te` ignore (its only referent,
  `app/proxy.py`, moved out — grep confirmed no other `te` token).
- Pushed branch `extract-hindsight-gate`, opened PR #34, merged (squash `592a232`).

## Execution outcomes / verification

- **New-repo CI:** run #272 (push→release) green; `v0.1.0` tag present; image pulls on
  VM 215, digest `sha256:70019dce…`.
- **llm-server PR #34:** all 6 lint jobs green (ruff, shellcheck, yamllint,
  markdownlint, **compose `config -q`**, codespell).
- **Deployed to VM 215 2026-06-21** (`sync-from-repo.sh` → `docker compose pull/up -d
  hindsight-gate`; **no mcp-proxy restart** — the gate is not a proxy backend).
  Container Up (healthy), `restarts=0`, image = the pinned digest. The SQLite
  `data/queue.db` **survived the image swap** (`queue_pending=5` carried over —
  durability check passed). Prometheus already scraping `/metrics`.

## Deltas from the plan

- **ruff `line-length = 120`, not 100** — the Prometheus `# HELP` strings are up to 110
  chars and don't wrap cleanly; same rule set as ai-wiki-mcp (E,F,W,I,UP,B) otherwise,
  with 4 safe autofixes applied (TimeoutError alias, quoted-annotation, import sort).
- **Orphaned host files left in place** — `sync-from-repo.sh` doesn't `--delete`, so the
  pre-extraction `mcp/hindsight-gate/{app,tests,Dockerfile,…}` remain on VM 215. They're
  inert (the container runs from the image; only `config.yaml` + `data/` are
  bind-mounted). The `sudo rm` cleanup was gated by the auto-mode safety classifier
  (host deletion beyond the authorized sync+pull+up-d) and deferred to Jay.
- **Second image on the publish pipeline** — this is the first reuse of the
  ai-wiki-mcp Gitea-Actions pipeline by a second repo, which makes the deferred
  hardening (a Gitea org + dedicated non-admin CI bot user instead of the admin
  password in `REGISTRY_TOKEN`) more pressing — see [[ai-wiki-mcp-publish-pipeline]].
