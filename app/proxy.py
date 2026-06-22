"""Transparent HTTP reverse proxy to Hindsight.

Everything the gate does not specially handle (recall, /config, /health,
/operations, /openapi.json, …) is forwarded verbatim to ``upstream`` so a single
base-URL swap on a producer is sufficient. Recall stays one local hop away.
"""

from __future__ import annotations

import httpx
from fastapi import Request, Response

# Hop-by-hop headers must not be forwarded (RFC 7230 §6.1), plus host/length which
# httpx/Starlette recompute for the new connection.
_HOP_BY_HOP = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
    "host",
    "content-length",
}


def _filter_headers(headers) -> dict[str, str]:
    return {k: v for k, v in headers.items() if k.lower() not in _HOP_BY_HOP}


async def forward(client: httpx.AsyncClient, request: Request, body: bytes | None = None) -> Response:
    """Forward ``request`` to the upstream client and return Hindsight's response.

    ``body`` may be passed pre-read (the retain handler reads it to decide whether
    to intercept, then falls back to forwarding for non-standard payloads).
    """
    if body is None:
        body = await request.body()

    # Preserve the raw path+query verbatim (no re-encoding) against the client's
    # base_url.
    target = request.url.path
    if request.url.query:
        target = f"{target}?{request.url.query}"

    upstream = await client.request(
        method=request.method,
        url=target,
        headers=_filter_headers(request.headers),
        content=body if body else None,
    )
    return Response(
        content=upstream.content,
        status_code=upstream.status_code,
        headers=_filter_headers(upstream.headers),
        media_type=upstream.headers.get("content-type"),
    )
