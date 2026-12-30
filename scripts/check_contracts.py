"""契约一致性检查（成员 6 维护）：在合并任何改动前确认冻结契约没有漂移。

    pip install pyyaml grpcio-tools==1.71.0
    python scripts/check_contracts.py

1. docker-compose.yml：服务名、container_name、宿主机端口映射、网络与环境变量名符合 AGENTS.md 第 2 节冻结端口表；
2. gen/python：用 grpcio-tools 重新编译 proto/*.proto，与仓库中的桩代码逐字节比较；
3. gen/go：proto 中每个 message、每个 service/rpc 都在生成代码里存在（无需 Go 工具链）。
任何一项不符即以非零码退出。
"""

from __future__ import annotations

import filecmp
import re
import sys
import tempfile
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
META_ENV = ["NODE_ID", "GRPC_ADDR", "ADVERTISE_ADDR", "HTTP_ADDR", "PEERS", "DATA_DIR"]
KV_ENV = ["NODE_ID", "SHARD_ID", "ROLE", "GRPC_ADDR", "ADVERTISE_ADDR", "HTTP_ADDR", "PEER_ADDR", "META_ADDRS",
          "REPLICATION_MODE", "DATA_DIR"]
VEC_ENV = KV_ENV + ["INDEX_TYPE", "VECTOR_DIM"]
# service -> (published ports, required environment variable names), from AGENTS.md section 2.
FROZEN = {
    **{f"meta-{i}": ([f"500{i}:5000", f"510{i}:5100"], META_ENV) for i in (1, 2, 3)},
    "gateway": (["8080:8080"], ["HTTP_ADDR", "META_ADDRS", "EMBEDDER_ADDR", "DEFAULT_REPLICATION_MODE",
                                "DEFAULT_INDEX_TYPE", "VIRTUAL_NODES"]),
    **{f"kv-s{s}-{r}": ([f"600{n}:6000", f"610{n}:6100"], KV_ENV)
       for n, (s, r) in enumerate([(1, "p"), (1, "r"), (2, "p"), (2, "r")], 1)},
    **{f"vec-s{s}-{r}": ([f"700{n}:7000", f"710{n}:7100"], VEC_ENV)
       for n, (s, r) in enumerate([(1, "p"), (1, "r"), (2, "p"), (2, "r")], 1)},
    "embedder": (["7200:7200", "7201:7201"], ["GRPC_ADDR", "HTTP_ADDR", "MODEL_NAME"]),
    "web-console": (["3000:80"], []),
    "chaos-agent": (["8090:8090"], ["HTTP_ADDR", "GATEWAY_URL", "CONTAINER_PREFIX"]),
}


def env_names(service: dict) -> set[str]:
    env = service.get("environment") or {}
    if isinstance(env, dict):
        return set(env)
    return {item.split("=", 1)[0] for item in env}


def check_compose() -> list[str]:
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    services = compose.get("services") or {}
    problems = []
    if compose.get("name") != "veckv":
        problems.append("compose project name must be `veckv`")
    if "veckv-net" not in (compose.get("networks") or {}):
        problems.append("network `veckv-net` is missing")
    for name, (ports, env) in FROZEN.items():
        service = services.get(name)
        if service is None:
            problems.append(f"service `{name}` is missing")
            continue
        if service.get("container_name") != f"veckv-{name}":
            problems.append(f"{name}: container_name must be veckv-{name}")
        published = [str(p) for p in service.get("ports") or []]
        if published != ports:
            problems.append(f"{name}: ports {published} != frozen {ports}")
        missing = [e for e in env if e not in env_names(service)]
        if missing:
            problems.append(f"{name}: missing environment variables {missing}")
        if "veckv-net" not in (service.get("networks") or []):
            problems.append(f"{name}: not attached to veckv-net")
    extra = sorted(set(services) - set(FROZEN))
    if extra:
        problems.append(f"unexpected services in the frozen compose file: {extra}")
    if "/var/run/docker.sock:/var/run/docker.sock" not in (services.get("chaos-agent", {}).get("volumes") or []):
        problems.append("chaos-agent must mount /var/run/docker.sock")
    return problems


def check_python_stubs() -> list[str]:
    from grpc_tools import protoc
    with tempfile.TemporaryDirectory() as tmp:
        protos = sorted(str(p) for p in (ROOT / "proto").glob("*.proto"))
        code = protoc.main(["protoc", f"-I{ROOT / 'proto'}", f"--python_out={tmp}", f"--grpc_python_out={tmp}", *protos])
        if code:
            return [f"grpc_tools.protoc failed with exit code {code}"]
        problems = []
        for fresh in sorted(Path(tmp).glob("*.py")):
            committed = ROOT / "gen" / "python" / fresh.name
            if not committed.exists():
                problems.append(f"gen/python/{fresh.name} is missing (run scripts/gen_proto.sh --python)")
            elif not filecmp.cmp(fresh, committed, shallow=False):
                problems.append(f"gen/python/{fresh.name} is stale (run scripts/gen_proto.sh --python)")
        return problems


def check_go_stubs() -> list[str]:
    problems = []
    for proto in sorted((ROOT / "proto").glob("*.proto")):
        text = proto.read_text(encoding="utf-8")
        package = re.search(r"^package\s+([\w.]+);", text, re.M).group(1)
        go_dir = ROOT / "gen" / "go" / (proto.stem + "pb")
        generated = "".join(p.read_text(encoding="utf-8") for p in go_dir.glob("*.go"))
        for message in re.findall(r"^message\s+(\w+)", text, re.M):
            if f"type {message} struct" not in generated:
                problems.append(f"gen/go/{go_dir.name}: message {message} missing")
        for service, body in re.findall(r"^service\s+(\w+)\s*\{(.*?)^\}", text, re.M | re.S):
            for rpc in re.findall(r"rpc\s+(\w+)\s*\(", body):
                if f'"/{package}.{service}/{rpc}"' not in generated:
                    problems.append(f"gen/go/{go_dir.name}: rpc {service}/{rpc} missing")
    return problems


def main() -> int:
    failed = False
    for title, check in (("docker-compose.yml 与冻结端口表", check_compose),
                         ("gen/python 与 proto 同步", check_python_stubs),
                         ("gen/go 覆盖全部 message 与 rpc", check_go_stubs)):
        problems = check()
        print(f"[{'OK' if not problems else 'FAIL'}] {title}")
        for problem in problems:
            print(f"   - {problem}")
        failed |= bool(problems)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
