"""HTTP API of the chaos agent (contract: AGENTS.md section 4)."""

from __future__ import annotations

import collections
import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable

import docker
from fastapi import FastAPI, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from chaos_agent.cluster import ALIAS_RE, ClusterProbe
from chaos_agent.config import Settings
from chaos_agent.docker_ops import (ContainerManager, container_health, container_labels, container_name,
                                    container_state)
from chaos_agent.errors import ChaosError, bad_request
from chaos_agent.netem import NetemController

log = logging.getLogger(__name__)

# Bring the control plane back first so data nodes can re-register immediately.
_START_ORDER = ("meta-", "embedder", "kv-", "vec-", "gateway", "web-console")


class TargetRequest(BaseModel):
    target: str = Field(..., min_length=1, max_length=128)


class RestartRequest(TargetRequest):
    wait_timeout_s: float | None = Field(None, ge=0, le=120)


class DelayRequest(TargetRequest):
    delay_ms: float = Field(0, ge=0, le=10_000)
    loss_pct: float = Field(0, ge=0, le=100)
    jitter_ms: float = Field(0, ge=0, le=10_000)


def _now_ms() -> int:
    return int(time.time() * 1000)


def _order(node_id: str) -> int:
    for index, prefix in enumerate(_START_ORDER):
        if node_id.startswith(prefix):
            return index
    return len(_START_ORDER)


def create_app(settings: Settings | None = None, manager: ContainerManager | None = None,
               probe: ClusterProbe | None = None,
               client_factory: Callable[[], Any] = lambda: docker.from_env(version="auto", timeout=10)) -> FastAPI:
    settings = settings or Settings.from_env()
    manager = manager or ContainerManager(settings, client_factory)
    probe = probe or ClusterProbe(settings)
    netem = NetemController(settings, manager)
    events: collections.deque[dict[str, Any]] = collections.deque(maxlen=500)
    events_lock = threading.Lock()

    app = FastAPI(title="VecKV Chaos Agent", version="1.0.0")
    app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
    app.state.settings, app.state.manager, app.state.probe, app.state.netem = settings, manager, probe, netem

    def record(action: str, target: str, ok: bool, started: float, **details: Any) -> dict[str, Any]:
        event = {"ts_ms": _now_ms(), "action": action, "target": target, "ok": ok,
                 "elapsed_ms": round((time.monotonic() - started) * 1000, 2), **details}
        with events_lock:
            events.append(event)
        return event

    def resolve(target: str) -> tuple[str, dict[str, Any]]:
        """Turn `raft-leader` / `kv-primary:shard-1` into a concrete node id."""
        lowered = target.strip().lower()
        if lowered == "raft-leader":
            leader = probe.find_leader()
            return leader.node_id, {"resolved_by": leader.source, "verified": leader.verified,
                                    "raft": {"leader_id": leader.node_id, "term": leader.term}}
        alias = ALIAS_RE.fullmatch(lowered)
        if alias:
            kind, role, shard = alias.groups()
            return probe.find_shard_node(kind, role, shard), {"resolved_by": "gateway"}
        return manager.normalize(target), {}

    def describe(container: Any) -> dict[str, Any]:
        name = container_name(container)
        state = netem.current(container)
        return {
            "name": name,
            "node_id": manager.node_id(name),
            "service": container_labels(container).get("com.docker.compose.service") or manager.node_id(name),
            "status": container_state(container),
            "health": container_health(container),
            "image": (container.attrs or {}).get("Image", ""),
            "delay_ms": state.delay_ms if state else 0,
            "loss_pct": state.loss_pct if state else 0,
            "jitter_ms": state.jitter_ms if state else 0,
            "netem_method": state.method if state else None,
        }

    def guarded(action: str, target: str, fn: Callable[[float], dict[str, Any]]) -> dict[str, Any]:
        started = time.monotonic()
        try:
            result = fn(started)
        except ChaosError as exc:
            record(action, target, False, started, error=exc.message)
            raise
        record(action, target, True, started, **{k: result[k] for k in ("node_id", "container") if k in result})
        return {"ok": True, "action": action, "target": target, **result,
                "elapsed_ms": round((time.monotonic() - started) * 1000, 2)}

    def restart_one(container: Any, wait_s: float) -> dict[str, Any]:
        name = container_name(container)
        with manager.lock(container):
            previous = manager.restart(container)
            netem.forget(name)  # a fresh network namespace has no qdisc
            ready, ready_ms = probe.wait_ready(manager, container, manager.service(container), wait_s)
        return {"node_id": manager.node_id(name), "container": name, "previous_status": previous,
                "status": container_state(container), "ready": ready, "ready_ms": round(ready_ms, 1)}

    # ---------------- error mapping (front end reads `error`/`detail`) ----------------
    @app.exception_handler(ChaosError)
    async def chaos_error(_: Request, exc: ChaosError) -> JSONResponse:
        return JSONResponse(status_code=exc.status, content={"ok": False, "error": exc.message, "detail": exc.message})

    @app.exception_handler(RequestValidationError)
    async def validation_error(_: Request, exc: RequestValidationError) -> JSONResponse:
        message = "; ".join(f"{'.'.join(str(p) for p in e['loc'][1:]) or 'body'}: {e['msg']}" for e in exc.errors())
        return JSONResponse(status_code=422, content={"ok": False, "error": f"invalid request: {message}",
                                                      "detail": message})

    # ---------------- routes ----------------
    @app.get("/health")
    def health() -> dict[str, Any]:
        return {"status": "ok", "node_id": "chaos-agent", "role": "controller",
                "docker": "connected" if manager.connected() else "unavailable",
                "prefix": settings.container_prefix}

    @app.get("/api/v1/chaos/containers")
    def containers() -> dict[str, Any]:
        items = [describe(c) for c in manager.list()]
        return {"ok": True, "count": len(items), "prefix": settings.container_prefix,
                "timestamp_ms": _now_ms(), "containers": items}

    @app.get("/api/v1/chaos/leader")
    def leader() -> dict[str, Any]:
        found = probe.find_leader()
        return {"ok": True, "node_id": found.node_id, "term": found.term, "source": found.source,
                "verified": found.verified, "container": settings.container_prefix + found.node_id}

    @app.get("/api/v1/chaos/events")
    def list_events(limit: int = Query(100, ge=1, le=500)) -> dict[str, Any]:
        with events_lock:
            items = list(events)[-limit:]
        return {"ok": True, "events": items}

    @app.post("/api/v1/chaos/kill")
    def kill(request: TargetRequest) -> dict[str, Any]:
        def run(started: float) -> dict[str, Any]:
            node_id, extra = resolve(request.target)
            container = manager.get(node_id)
            with manager.lock(container):
                previous, killed_at, call_ms = manager.kill(container)
                netem.forget(container_name(container))
            return {"node_id": node_id, "container": container_name(container), "previous_status": previous,
                    "killed_at_ms": killed_at, "docker_call_ms": round(call_ms, 1), **extra}
        return guarded("kill", request.target, run)

    @app.post("/api/v1/chaos/restart")
    def restart(request: RestartRequest) -> dict[str, Any]:
        wait_s = settings.restart_wait_s if request.wait_timeout_s is None else request.wait_timeout_s

        def run_all(_: float) -> dict[str, Any]:
            # Listing is sparse; mutate fully inspected containers.
            stopped = [manager.get(manager.node_id(container_name(c))) for c in manager.list()
                       if container_state(c) != "running" and not manager.is_self(c)
                       and manager.node_id(container_name(c)) not in settings.protected]
            stopped.sort(key=lambda c: (_order(manager.node_id(container_name(c))), container_name(c)))
            if not stopped:
                return {"results": [], "restarted": 0, "ready": True}
            for container in stopped:  # start in dependency order, then wait in parallel
                manager.restart(container)
                netem.forget(container_name(container))
            with ThreadPoolExecutor(max_workers=len(stopped)) as pool:
                waits = list(pool.map(lambda c: probe.wait_ready(manager, c, manager.service(c), wait_s), stopped))
            results = [{"node_id": manager.node_id(container_name(c)), "container": container_name(c),
                        "status": container_state(c), "ready": ready, "ready_ms": round(ms, 1)}
                       for c, (ready, ms) in zip(stopped, waits)]
            return {"results": results, "restarted": len(results), "ready": all(r["ready"] for r in results)}

        def run_one(_: float) -> dict[str, Any]:
            node_id, extra = resolve(request.target)
            result = restart_one(manager.get(node_id), wait_s)
            return {**result, "results": [result], **extra}

        if request.target.strip().lower() == "all":
            return guarded("restart", "all", run_all)
        return guarded("restart", request.target, run_one)

    @app.post("/api/v1/chaos/delay")
    def delay(request: DelayRequest) -> dict[str, Any]:
        if request.jitter_ms > request.delay_ms:
            raise bad_request("jitter_ms must not exceed delay_ms")

        def run(_: float) -> dict[str, Any]:
            node_id, extra = resolve(request.target)
            container = manager.get(node_id)
            with manager.lock(container):
                if manager.reload(container) != "running":
                    raise ChaosError(409, f"{container_name(container)} is not running")
                applied = netem.apply(container, request.delay_ms, request.loss_pct, request.jitter_ms)
            return {"node_id": node_id, "container": container_name(container), "delay_ms": request.delay_ms,
                    "loss_pct": request.loss_pct, "jitter_ms": request.jitter_ms,
                    "cleared": request.delay_ms == 0 and request.loss_pct == 0, **applied, **extra}
        return guarded("delay", request.target, run)

    return app
