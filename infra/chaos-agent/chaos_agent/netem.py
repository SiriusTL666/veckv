"""Linux `tc netem` delay/loss injection into a target container's network namespace.

`auto` mode first runs `tc` inside the target (meta-raft and kv-shard images ship iproute2).
Targets without `tc` (vector shards, embedder, gateway) get a short-lived helper container
that joins the target's network namespace with NET_ADMIN, so no teammate image has to change.
"""

from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass
from typing import Any

from docker import errors as docker_errors

from chaos_agent.config import Settings
from chaos_agent.docker_ops import ContainerManager, container_name, container_state, started_at
from chaos_agent.errors import upstream

log = logging.getLogger(__name__)

# Messages `tc qdisc del` prints when there is no custom root qdisc, i.e. already cleared.
_ALREADY_CLEAR = ("handle of zero", "no such file or directory", "invalid handle", "cannot find specified qdisc")
_NO_TC = ("executable file not found", "no such file or directory: unknown", "not found in $path")


def _ms(value: float) -> str:
    return f"{value:g}ms"


def tc_args(interface: str, delay_ms: float, loss_pct: float, jitter_ms: float = 0) -> list[str]:
    if delay_ms <= 0 and loss_pct <= 0:
        return ["qdisc", "del", "dev", interface, "root"]
    args = ["qdisc", "replace", "dev", interface, "root", "netem"]
    if delay_ms > 0:
        args += ["delay", _ms(delay_ms)]
        if jitter_ms > 0:
            args.append(_ms(jitter_ms))
    if loss_pct > 0:
        args += ["loss", f"{loss_pct:g}%"]
    return args


@dataclass
class NetemState:
    delay_ms: float
    loss_pct: float
    jitter_ms: float
    method: str
    applied_at_ms: int
    started_at: str


class NetemController:
    def __init__(self, settings: Settings, manager: ContainerManager):
        self.settings = settings
        self.manager = manager
        self._states: dict[str, NetemState] = {}
        self._guard = threading.Lock()
        self._helper_image = settings.netem_helper_image

    # ---------- state ----------
    def forget(self, name: str) -> None:
        with self._guard:
            self._states.pop(name, None)

    def current(self, container: Any, *, inspect: bool = True) -> NetemState | None:
        """Rules live in the container's netns, so a stop or restart silently clears them."""
        name = container_name(container)
        with self._guard:
            state = self._states.get(name)
        if state is None:
            return None
        if container_state(container) != "running":
            self.forget(name)
            return None
        if inspect:
            try:
                fresh = self.manager.client.containers.get(name)
            except Exception:
                return state
            if container_state(fresh) != "running" or started_at(fresh) != state.started_at:
                self.forget(name)
                return None
        return state

    # ---------- execution ----------
    def helper_image(self) -> str:
        if not self._helper_image:
            me = self.manager.self_container()
            if me is None:
                raise upstream("no tc available in target and NETEM_HELPER_IMAGE is not set")
            self._helper_image = me.attrs.get("Image") or me.image.id
        return self._helper_image

    def _exec(self, container: Any, args: list[str]) -> tuple[int, str]:
        result = container.exec_run(["tc", *args], user="root", privileged=True)
        output = (result.output or b"").decode("utf-8", "replace").strip()
        return (1 if result.exit_code is None else result.exit_code), output

    def _sidecar(self, container: Any, args: list[str]) -> tuple[int, str]:
        try:
            output = self.manager.client.containers.run(
                self.helper_image(), command=args, entrypoint=["tc"],
                network_mode=f"container:{container.id}", cap_add=["NET_ADMIN"], user="root",
                remove=True, stdout=True, stderr=True, labels={"veckv.chaos.helper": "netem"},
            )
            return 0, (output or b"").decode("utf-8", "replace").strip()
        except docker_errors.ContainerError as exc:
            stderr = exc.stderr.decode("utf-8", "replace") if isinstance(exc.stderr, bytes) else str(exc.stderr or exc)
            return exc.exit_status or 1, stderr.strip()

    def apply(self, container: Any, delay_ms: float, loss_pct: float, jitter_ms: float = 0) -> dict[str, Any]:
        name = container_name(container)
        args = tc_args(self.settings.netem_interface, delay_ms, loss_pct, jitter_ms)
        clearing = args[1] == "del"
        attempts: list[str] = []
        methods = {"auto": ("exec", "sidecar"), "exec": ("exec",), "sidecar": ("sidecar",)}[self.settings.netem_mode]
        for method in methods:
            try:
                code, output = (self._exec if method == "exec" else self._sidecar)(container, args)
            except Exception as exc:
                code, output = 1, str(exc)
            lowered = output.lower()
            # A missing binary must never be mistaken for "nothing to clear".
            missing_tc = code in (126, 127) or any(m in lowered for m in _NO_TC)
            if not missing_tc and (code == 0 or (clearing and any(m in lowered for m in _ALREADY_CLEAR))):
                break
            attempts.append(f"{method}: {output or 'exit ' + str(code)}")
            # Fall back only when the target simply lacks tc or the privilege to use it.
            if method == "exec" and not (missing_tc or "operation not permitted" in lowered):
                raise upstream(f"tc failed in {name}: {output or 'exit ' + str(code)}")
        else:
            raise upstream(f"tc failed in {name}: " + " | ".join(attempts))

        container.reload()
        with self._guard:
            if clearing:
                self._states.pop(name, None)
            else:
                self._states[name] = NetemState(delay_ms, loss_pct, jitter_ms, method,
                                                int(time.time() * 1000), started_at(container))
        log.warning("netem applied", extra={"container": name, "method": method, "tc": " ".join(args)})
        return {"method": method, "command": "tc " + " ".join(args)}
