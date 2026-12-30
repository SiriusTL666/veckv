"""Environment-driven settings for the chaos agent (names frozen in docker-compose.yml)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Mapping


def _split(raw: str) -> tuple[str, ...]:
    return tuple(part.strip() for part in raw.split(",") if part.strip())


def _float(env: Mapping[str, str], key: str, default: float, low: float, high: float) -> float:
    raw = env.get(key, "").strip()
    if not raw:
        return default
    value = float(raw)
    if not low <= value <= high:
        raise ValueError(f"{key} must be within [{low}, {high}], got {value}")
    return value


@dataclass(frozen=True)
class Settings:
    http_host: str = "0.0.0.0"
    http_port: int = 8090
    gateway_url: str = "http://gateway:8080"
    container_prefix: str = "veckv-"
    # Direct Meta HTTP endpoints, used to double-check the Raft leader reported by the gateway.
    meta_http_addrs: tuple[str, ...] = ("meta-1:5100", "meta-2:5100", "meta-3:5100")
    netem_interface: str = "eth0"
    # auto: `tc` inside the target container first, helper sidecar in its netns as fallback.
    netem_mode: str = "auto"
    netem_helper_image: str = ""
    protected: tuple[str, ...] = ("chaos-agent",)
    http_timeout_s: float = 1.5
    restart_wait_s: float = 12.0
    stop_timeout_s: int = 3

    @classmethod
    def from_env(cls, env: Mapping[str, str] = os.environ) -> "Settings":
        host, _, port = env.get("HTTP_ADDR", "0.0.0.0:8090").strip().rpartition(":")
        if not port.isdigit() or not 1 <= int(port) <= 65535:
            raise ValueError("HTTP_ADDR must look like host:port")
        prefix = env.get("CONTAINER_PREFIX", cls.container_prefix).strip()
        if not prefix:
            raise ValueError("CONTAINER_PREFIX must not be empty")
        mode = env.get("NETEM_MODE", cls.netem_mode).strip().lower()
        if mode not in ("auto", "exec", "sidecar"):
            raise ValueError("NETEM_MODE must be auto, exec or sidecar")
        return cls(
            http_host=host.strip("[]") or "0.0.0.0",
            http_port=int(port),
            gateway_url=env.get("GATEWAY_URL", cls.gateway_url).strip().rstrip("/"),
            container_prefix=prefix,
            meta_http_addrs=_split(env.get("META_HTTP_ADDRS", "")) or cls.meta_http_addrs,
            netem_interface=env.get("NETEM_INTERFACE", cls.netem_interface).strip() or cls.netem_interface,
            netem_mode=mode,
            netem_helper_image=env.get("NETEM_HELPER_IMAGE", "").strip(),
            protected=_split(env.get("PROTECTED_TARGETS", "")) or cls.protected,
            http_timeout_s=_float(env, "HTTP_TIMEOUT_S", cls.http_timeout_s, 0.1, 30),
            restart_wait_s=_float(env, "RESTART_WAIT_S", cls.restart_wait_s, 0, 120),
            stop_timeout_s=int(_float(env, "STOP_TIMEOUT_S", cls.stop_timeout_s, 0, 60)),
        )
