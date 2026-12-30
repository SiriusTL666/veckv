"""Docker SDK wrapper that can only ever touch this project's `CONTAINER_PREFIX` containers."""

from __future__ import annotations

import contextlib
import logging
import os
import re
import threading
import time
from typing import Any, Callable, Iterator

from docker import errors as docker_errors

from chaos_agent.config import Settings
from chaos_agent.errors import ChaosError, bad_request, conflict, forbidden, not_found, unavailable, upstream

log = logging.getLogger(__name__)

TARGET_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}")
# The web console only accepts these container states.
STATES = ("running", "exited", "paused", "restarting", "created", "dead")
COMPOSE_PROJECT = "com.docker.compose.project"
COMPOSE_SERVICE = "com.docker.compose.service"


def container_name(container: Any) -> str:
    attrs = container.attrs or {}
    name = attrs.get("Name") or (attrs.get("Names") or [""])[0]
    return str(name).lstrip("/")


def container_labels(container: Any) -> dict[str, str]:
    attrs = container.attrs or {}
    labels = attrs.get("Labels")
    if labels is None:
        labels = (attrs.get("Config") or {}).get("Labels")
    return dict(labels or {})


def container_state(container: Any) -> str:
    state = (container.attrs or {}).get("State")
    if isinstance(state, dict):
        state = state.get("Status")
    state = str(state or "").lower()
    if state in STATES:
        return state
    return "exited" if state == "removing" else "dead"


def container_health(container: Any) -> str | None:
    attrs = container.attrs or {}
    state = attrs.get("State")
    if isinstance(state, dict):
        return (state.get("Health") or {}).get("Status") or None
    match = re.search(r"\((healthy|unhealthy|health: starting)\)", str(attrs.get("Status") or ""))
    if not match:
        return None
    return "starting" if match.group(1) == "health: starting" else match.group(1)


def started_at(container: Any) -> str:
    state = (container.attrs or {}).get("State")
    return str(state.get("StartedAt") or "") if isinstance(state, dict) else ""


class ContainerManager:
    def __init__(self, settings: Settings, client_factory: Callable[[], Any], self_id: str | None = None):
        self.settings = settings
        self._factory = client_factory
        self._client: Any = None
        self._client_lock = threading.Lock()
        self._locks: dict[str, threading.Lock] = {}
        self._locks_guard = threading.Lock()
        self._project: str | None = None
        self._project_known = False
        self._self_id = os.environ.get("HOSTNAME", "") if self_id is None else self_id

    # ---------- connection ----------
    @property
    def client(self) -> Any:
        with self._client_lock:
            if self._client is None:
                try:
                    client = self._factory()
                    client.ping()
                except Exception as exc:  # docker may be down; never crash the process
                    raise unavailable(f"Docker daemon is unavailable: {exc}") from exc
                self._client = client
            return self._client

    def connected(self) -> bool:
        try:
            self.client.ping()
            return True
        except Exception:
            with self._client_lock:
                self._client = None
            return False

    # ---------- scoping ----------
    def self_container(self) -> Any:
        if not self._self_id:
            return None
        try:
            return self.client.containers.get(self._self_id)
        except Exception:
            return None

    def project(self) -> str | None:
        """Compose project of the agent itself; other compose projects are never touched."""
        if not self._project_known:
            try:
                self.client
            except ChaosError:
                return None
            me = self.self_container()
            self._project = container_labels(me).get(COMPOSE_PROJECT) if me is not None else None
            self._project_known = True
        return self._project

    def is_self(self, container: Any) -> bool:
        cid = str((container.attrs or {}).get("Id") or getattr(container, "id", "") or "")
        return bool(self._self_id) and cid.startswith(self._self_id)

    def in_scope(self, container: Any) -> bool:
        if not container_name(container).startswith(self.settings.container_prefix):
            return False
        project = self.project()
        return project is None or container_labels(container).get(COMPOSE_PROJECT) == project

    def node_id(self, name: str) -> str:
        prefix = self.settings.container_prefix
        return name[len(prefix):] if name.startswith(prefix) else name

    def service(self, container: Any) -> str:
        """DNS name inside the compose network (falls back to the node id)."""
        return container_labels(container).get(COMPOSE_SERVICE) or self.node_id(container_name(container))

    def normalize(self, target: str) -> str:
        target = target.strip().lstrip("/")
        if target.startswith(self.settings.container_prefix):
            target = target[len(self.settings.container_prefix):]
        if not TARGET_RE.fullmatch(target):
            raise bad_request(f"invalid target {target!r}")
        return target

    # ---------- queries ----------
    def list(self) -> list[Any]:
        try:
            found = self.client.containers.list(
                all=True, sparse=True, filters={"name": self.settings.container_prefix})
        except ChaosError:
            raise
        except Exception as exc:
            raise upstream(f"Docker list failed: {exc}") from exc
        return sorted((c for c in found if self.in_scope(c)), key=container_name)

    def get(self, target: str, *, allow_protected: bool = False) -> Any:
        node = self.normalize(target)
        if not allow_protected and node in self.settings.protected:
            raise forbidden(f"{node} is protected and cannot be targeted")
        name = self.settings.container_prefix + node
        try:
            container = self.client.containers.get(name)
        except ChaosError:
            raise
        except docker_errors.NotFound as exc:
            raise not_found(f"container {name} does not exist") from exc
        except Exception as exc:
            raise upstream(f"Docker inspect {name} failed: {exc}") from exc
        if container_name(container) != name or not self.in_scope(container):
            raise not_found(f"container {name} does not belong to this cluster")
        if not allow_protected and self.is_self(container):
            raise forbidden("the chaos agent cannot target itself")
        return container

    @contextlib.contextmanager
    def lock(self, container: Any) -> Iterator[None]:
        name = container_name(container)
        with self._locks_guard:
            lock = self._locks.setdefault(name, threading.Lock())
        with lock:
            yield

    # ---------- mutations ----------
    def reload(self, container: Any) -> str:
        try:
            container.reload()
        except Exception as exc:
            raise upstream(f"Docker inspect {container_name(container)} failed: {exc}") from exc
        return container_state(container)

    def kill(self, container: Any) -> tuple[str, int, float]:
        """SIGKILL; returns (previous state, epoch ms when the signal was issued, duration of the Docker call).

        The timestamp is taken *before* the call: Docker only returns after tearing the container down
        (~0.4 s here), while the process itself is gone right after the signal, so RTO is measured from it.
        """
        name = container_name(container)
        previous = self.reload(container)
        if previous not in ("running", "restarting", "paused"):
            raise conflict(f"{name} is not running ({previous})")
        issued_ms = int(time.time() * 1000)
        started = time.monotonic()
        try:
            container.kill()
        except Exception as exc:
            raise upstream(f"Docker kill {name} failed: {exc}") from exc
        call_ms = (time.monotonic() - started) * 1000
        log.warning("killed container", extra={"container": name, "previous": previous, "docker_call_ms": round(call_ms)})
        return previous, issued_ms, call_ms

    def restart(self, container: Any) -> str:
        """Start a stopped container, unpause a paused one, or restart a running one."""
        name = container_name(container)
        previous = self.reload(container)
        try:
            if previous == "paused":
                container.unpause()
            elif previous in ("running", "restarting"):
                container.restart(timeout=self.settings.stop_timeout_s)
            else:
                container.start()
        except Exception as exc:
            raise upstream(f"Docker restart {name} failed: {exc}") from exc
        log.warning("restarted container", extra={"container": name, "previous": previous})
        return previous
