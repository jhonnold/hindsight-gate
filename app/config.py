"""Gate configuration — loaded from ``config.yaml`` (bind-mounted) with a few
optional environment overrides.

The gate has **no secrets**: it sits on the internal ``app-net`` bridge in front
of an unauthenticated Hindsight. Everything here is operational tuning.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field

import yaml


@dataclass(frozen=True)
class Window:
    """A drain window in local (``timezone``) wall-clock, ``HH:MM`` 24h.

    A window may wrap midnight (``start`` > ``end``), e.g. 23:00→06:00.
    """

    start: str
    end: str


@dataclass(frozen=True)
class GateConfig:
    timezone: str
    upstream: str  # Hindsight base URL, no trailing slash
    windows: list[Window] = field(default_factory=list)
    spacing_seconds: float = 5.0
    submit_timeout_seconds: float = 30.0  # httpx timeout for the async submit POST + each poll GET
    op_poll_interval_seconds: float = 15.0  # how often to poll GET /operations/{id} while running
    op_deadline_seconds: float = 3600.0  # per-op ceiling; demote + retry next window if exceeded
    poll_interval_seconds: float = 15.0  # idle window/queue re-check (distinct from op poll)
    proxy_timeout_seconds: float = 60.0  # passthrough (recall/config/health) — keep snappy
    data_dir: str = "/app/data"

    @property
    def db_path(self) -> str:
        return os.path.join(self.data_dir, "queue.db")


def load_config(path: str | None = None) -> GateConfig:
    path = path or os.environ.get("HINDSIGHT_GATE_CONFIG", "/app/config.yaml")
    data: dict = {}
    if os.path.isfile(path):
        with open(path, encoding="utf-8") as f:
            data = yaml.safe_load(f) or {}

    drain = data.get("drain") or {}
    windows = [Window(str(w["start"]), str(w["end"])) for w in (data.get("windows") or [])]

    upstream = (
        os.environ.get("HINDSIGHT_GATE_UPSTREAM")
        or data.get("hindsight_base_url")
        or "http://hindsight:8888"
    ).rstrip("/")

    return GateConfig(
        timezone=os.environ.get("HINDSIGHT_GATE_TZ") or data.get("timezone") or "America/Phoenix",
        upstream=upstream,
        windows=windows,
        spacing_seconds=float(drain.get("spacing_seconds", 5.0)),
        submit_timeout_seconds=float(drain.get("submit_timeout_seconds", 30.0)),
        op_poll_interval_seconds=float(drain.get("op_poll_interval_seconds", 15.0)),
        op_deadline_seconds=float(drain.get("op_deadline_seconds", 3600.0)),
        poll_interval_seconds=float(drain.get("poll_interval_seconds", 15.0)),
        proxy_timeout_seconds=float(data.get("proxy_timeout_seconds", 60.0)),
        data_dir=os.environ.get("HINDSIGHT_GATE_DATA") or data.get("data_dir") or "/app/data",
    )
