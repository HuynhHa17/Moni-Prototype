"""Client for Azure Sentinel ``GET /status`` (spec v12, sections 2 and 5.1).

Sentinel answers over the public path with the state of the cloud nodes it
can see from inside Azure, for example ``{"cloud-workload": "up"}``. The
Engine uses it to tell "VPN cut" from "cloud VM down".

Until PR 4 deploys Sentinel, or whenever the call fails, every node is
reported ``UNKNOWN``: no data never means healthy.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import json
import logging
from pathlib import Path
import urllib.error
import urllib.request

from correlator import DOWN, UNKNOWN, UP

log = logging.getLogger("sentinel_client")

_STATES = {"up": UP, "down": DOWN}


@dataclass
class SentinelStatus:
    reachable: bool
    nodes: dict[str, str] = field(default_factory=dict)
    error: str = ""

    def state(self, node_id: str) -> str:
        """obs from Sentinel's point of view; UNKNOWN when not reported."""
        return self.nodes.get(node_id, UNKNOWN)


class SentinelClient:
    def __init__(self, url: str = "", token_file: str | Path | None = None,
                 timeout: float = 2.0, opener=None):
        self.url = (url or "").rstrip("/")
        self.token_file = Path(token_file) if token_file else None
        self.timeout = timeout
        self._open = opener or urllib.request.urlopen

    @property
    def configured(self) -> bool:
        return bool(self.url)

    def _token(self) -> str:
        if self.token_file is None:
            return ""
        return self.token_file.read_text(encoding="utf-8").strip()

    def status(self) -> SentinelStatus:
        if not self.configured:
            return SentinelStatus(reachable=False, error="sentinel URL not configured")
        try:
            request = urllib.request.Request(f"{self.url}/status", method="GET")
            token = self._token()
            if token:
                request.add_header("Authorization", f"Bearer {token}")
            with self._open(request, timeout=self.timeout) as response:
                body = json.loads(response.read().decode("utf-8"))
        except (OSError, ValueError, urllib.error.URLError) as exc:
            log.warning("sentinel /status failed: %s", exc)
            return SentinelStatus(reachable=False, error=str(exc))
        if not isinstance(body, dict):
            return SentinelStatus(reachable=False, error="status body is not a JSON object")
        nodes = {
            str(name): _STATES.get(str(value).lower(), UNKNOWN)
            for name, value in body.items()
            if isinstance(value, str)
        }
        return SentinelStatus(reachable=True, nodes=nodes)


def vpn_tunnel_obs(tailscale_up: int, tailscale_total: int, sentinel_reachable: bool) -> str:
    """obs(vpn-tunnel), spec v12 section 5.1.

    UP when at least one path=tailscale target has up == 1; DOWN when all of
    them are down (the caller applies the 60 s hold) while Sentinel still
    answers on the public path; UNKNOWN when both paths are lost or there is
    no tailscale target to judge by.
    """
    if tailscale_total <= 0:
        return UNKNOWN
    if tailscale_up > 0:
        return UP
    return DOWN if sentinel_reachable else UNKNOWN
