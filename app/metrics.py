"""Lightweight Prometheus metrics for the gate.

Hand-rendered text format — no extra dependency. Counters reset on restart
(Prometheus handles that); gauges are sampled at scrape time.
"""

from __future__ import annotations


class Metrics:
    def __init__(self) -> None:
        self.retain_received_total = 0  # retain items accepted from producers
        self.coalesced_total = 0  # items folded into an existing pending op
        self.submitted_total = 0  # async submits Hindsight accepted (operation_id returned)
        self.drained_total = 0  # ops that polled through to terminal success
        self.drain_failed_total = 0  # submit non-2xx, or op polled to terminal failure
        self.drain_timeout_total = 0  # ops that hit op_deadline_seconds while still running
        self.last_drain_timestamp = 0.0  # epoch seconds of last successful drain

    def render(self, *, queue_depth: int, pending: int, inflight: int, paused: bool, in_window: bool) -> str:
        lines = [
            "# HELP hindsight_gate_retain_received_total Retain items accepted from producers.",
            "# TYPE hindsight_gate_retain_received_total counter",
            f"hindsight_gate_retain_received_total {self.retain_received_total}",
            "# HELP hindsight_gate_coalesced_total Items folded into an existing pending op.",
            "# TYPE hindsight_gate_coalesced_total counter",
            f"hindsight_gate_coalesced_total {self.coalesced_total}",
            "# HELP hindsight_gate_submitted_total Async submits Hindsight accepted (operation_id returned).",
            "# TYPE hindsight_gate_submitted_total counter",
            f"hindsight_gate_submitted_total {self.submitted_total}",
            "# HELP hindsight_gate_drained_total Ops successfully delivered to Hindsight.",
            "# TYPE hindsight_gate_drained_total counter",
            f"hindsight_gate_drained_total {self.drained_total}",
            "# HELP hindsight_gate_drain_failed_total Drain attempts that failed.",
            "# TYPE hindsight_gate_drain_failed_total counter",
            f"hindsight_gate_drain_failed_total {self.drain_failed_total}",
            "# HELP hindsight_gate_drain_timeout_total Ops that hit op_deadline_seconds while still running.",
            "# TYPE hindsight_gate_drain_timeout_total counter",
            f"hindsight_gate_drain_timeout_total {self.drain_timeout_total}",
            "# HELP hindsight_gate_queue_depth Pending + inflight ops in the durable queue.",
            "# TYPE hindsight_gate_queue_depth gauge",
            f"hindsight_gate_queue_depth {queue_depth}",
            "# HELP hindsight_gate_queue_pending Pending ops awaiting a drain window.",
            "# TYPE hindsight_gate_queue_pending gauge",
            f"hindsight_gate_queue_pending {pending}",
            "# HELP hindsight_gate_queue_inflight Ops currently being delivered to Hindsight.",
            "# TYPE hindsight_gate_queue_inflight gauge",
            f"hindsight_gate_queue_inflight {inflight}",
            "# HELP hindsight_gate_last_drain_timestamp_seconds Unix time of the last successful drain.",
            "# TYPE hindsight_gate_last_drain_timestamp_seconds gauge",
            f"hindsight_gate_last_drain_timestamp_seconds {self.last_drain_timestamp}",
            "# HELP hindsight_gate_paused Whether draining is administratively paused (1/0).",
            "# TYPE hindsight_gate_paused gauge",
            f"hindsight_gate_paused {1 if paused else 0}",
            "# HELP hindsight_gate_in_window Whether the current time is inside a drain window (1/0).",
            "# TYPE hindsight_gate_in_window gauge",
            f"hindsight_gate_in_window {1 if in_window else 0}",
        ]
        return "\n".join(lines) + "\n"
