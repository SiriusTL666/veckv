from conftest import body

from chaos_agent.config import Settings
from chaos_agent.netem import tc_args


# ---------------- health & listing ----------------
def test_health_matches_contract(client):
    data = body(client.get("/health"))
    assert {k: data[k] for k in ("status", "node_id", "role")} == {
        "status": "ok", "node_id": "chaos-agent", "role": "controller"}
    assert data["docker"] == "connected"


def test_health_survives_docker_outage(client, docker_client):
    docker_client.up = False
    response = client.get("/health")
    assert response.status_code == 200 and body(response)["docker"] == "unavailable"
    listing = client.get("/api/v1/chaos/containers")
    assert listing.status_code == 503 and body(listing)["ok"] is False


def test_containers_only_lists_this_project(client):
    data = body(client.get("/api/v1/chaos/containers"))
    names = [c["name"] for c in data["containers"]]
    assert "veckv-meta-1" in names and "veckv-chaos-agent" in names
    assert "veckv-other" not in names and "redis-prod" not in names
    meta = next(c for c in data["containers"] if c["name"] == "veckv-meta-1")
    # Fields consumed by web-console normalizeContainers(): name/node_id, status, delay_ms.
    assert meta["node_id"] == "meta-1" and meta["status"] == "running" and meta["delay_ms"] == 0
    assert meta["health"] == "healthy"


def test_containers_report_exited_state(client, docker_client):
    docker_client.containers.items["veckv-kv-s1-r"].kill()
    data = body(client.get("/api/v1/chaos/containers"))
    assert next(c for c in data["containers"] if c["node_id"] == "kv-s1-r")["status"] == "exited"


# ---------------- kill ----------------
def test_kill_named_container(client, docker_client):
    response = client.post("/api/v1/chaos/kill", json={"target": "kv-s1-p"})
    data = body(response)
    assert response.status_code == 200 and data["ok"] is True
    assert data["node_id"] == "kv-s1-p" and data["container"] == "veckv-kv-s1-p"
    assert data["previous_status"] == "running" and data["killed_at_ms"] > 0 and "elapsed_ms" in data
    assert data["docker_call_ms"] >= 0  # killed_at_ms is stamped before the (slow) Docker call returns
    assert docker_client.containers.items["veckv-kv-s1-p"].state == "exited"


def test_kill_accepts_prefixed_name(client, docker_client):
    assert client.post("/api/v1/chaos/kill", json={"target": "veckv-embedder"}).status_code == 200
    assert docker_client.containers.items["veckv-embedder"].state == "exited"


def test_kill_raft_leader_confirmed_with_meta(client, docker_client):
    data = body(client.post("/api/v1/chaos/kill", json={"target": "raft-leader"}))
    assert data["node_id"] == "meta-2" and data["resolved_by"] == "gateway" and data["verified"] is True
    assert data["raft"] == {"leader_id": "meta-2", "term": 3}
    assert docker_client.containers.items["veckv-meta-2"].state == "exited"
    assert docker_client.containers.items["veckv-meta-1"].state == "running"


def test_kill_raft_leader_with_stale_gateway_view(client, cluster, docker_client):
    cluster.gateway_leader = "meta-1"  # gateway lags; meta-1 already stepped down
    cluster.raft = {"meta-1": ("FOLLOWER", 4), "meta-2": ("FOLLOWER", 4), "meta-3": ("LEADER", 4)}
    data = body(client.post("/api/v1/chaos/kill", json={"target": "raft-leader"}))
    assert data["node_id"] == "meta-3" and data["resolved_by"] == "meta"
    assert docker_client.containers.items["veckv-meta-1"].state == "running"


def test_kill_raft_leader_when_gateway_is_down(client, cluster):
    cluster.gateway_up = False
    data = body(client.post("/api/v1/chaos/kill", json={"target": "raft-leader"}))
    assert data["node_id"] == "meta-2" and data["resolved_by"] == "meta"


def test_kill_raft_leader_without_leader(client, cluster):
    cluster.raft = {"meta-1": ("CANDIDATE", 9), "meta-2": ("FOLLOWER", 9)}
    cluster.gateway_leader = ""
    response = client.post("/api/v1/chaos/kill", json={"target": "raft-leader"})
    assert response.status_code == 409 and "no Raft leader" in body(response)["error"]


def test_kill_shard_primary_alias(client, cluster, docker_client):
    data = body(client.post("/api/v1/chaos/kill", json={"target": "vec-primary:shard-1"}))
    assert data["node_id"] == "vec-s1-p" and docker_client.containers.items["veckv-vec-s1-p"].state == "exited"
    cluster.shards[0]["kv_nodes"][0]["alive"] = False
    cluster.shards[0]["kv_nodes"][1]["role"] = "PRIMARY"  # replica was promoted
    assert body(client.post("/api/v1/chaos/kill", json={"target": "kv-primary:shard-1"}))["node_id"] == "kv-s1-r"
    missing = client.post("/api/v1/chaos/kill", json={"target": "kv-primary:shard-9"})
    assert missing.status_code == 404


def test_kill_rejections(client, docker_client):
    cases = {"does-not-exist": 404, "other": 404, "chaos-agent": 403, "../etc": 400, "raft leader": 400}
    for target, status in cases.items():
        response = client.post("/api/v1/chaos/kill", json={"target": target})
        assert response.status_code == status, target
        assert body(response)["ok"] is False and body(response)["error"]
    docker_client.containers.items["veckv-kv-s1-r"].kill()
    again = client.post("/api/v1/chaos/kill", json={"target": "kv-s1-r"})
    assert again.status_code == 409 and "not running" in body(again)["error"]
    assert client.post("/api/v1/chaos/kill", json={}).status_code == 422


# ---------------- restart ----------------
def test_restart_killed_container_waits_for_health(client, docker_client):
    docker_client.containers.items["veckv-meta-1"].kill()
    data = body(client.post("/api/v1/chaos/restart", json={"target": "meta-1"}))
    assert data["ok"] is True and data["ready"] is True and data["previous_status"] == "exited"
    assert data["status"] == "running" and docker_client.containers.items["veckv-meta-1"].state == "running"


def test_restart_running_container_restarts_it(client, docker_client):
    starts = docker_client.containers.items["veckv-gateway"].starts
    assert body(client.post("/api/v1/chaos/restart", json={"target": "gateway"}))["previous_status"] == "running"
    assert docker_client.containers.items["veckv-gateway"].starts == starts + 1


def test_restart_reports_not_ready(client, cluster, docker_client):
    docker_client.containers.items["veckv-kv-s1-p"].kill()
    cluster.unhealthy.add("kv-s1-p")
    data = body(client.post("/api/v1/chaos/restart", json={"target": "kv-s1-p", "wait_timeout_s": 0.3}))
    assert data["ok"] is True and data["ready"] is False and data["status"] == "running"


def test_restart_all_starts_only_stopped_in_order(client, docker_client):
    items = docker_client.containers.items
    for name in ("veckv-vec-s1-p", "veckv-meta-2", "veckv-gateway"):
        items[name].kill()
    untouched = items["veckv-kv-s1-p"].starts
    data = body(client.post("/api/v1/chaos/restart", json={"target": "all"}))
    assert data["restarted"] == 3 and data["ready"] is True
    assert [r["node_id"] for r in data["results"]] == ["meta-2", "vec-s1-p", "gateway"]
    assert items["veckv-kv-s1-p"].starts == untouched and items["veckv-other"].state == "running"
    assert body(client.post("/api/v1/chaos/restart", json={"target": "all"}))["restarted"] == 0


# ---------------- delay ----------------
def test_delay_inside_target_and_clear(client, docker_client):
    data = body(client.post("/api/v1/chaos/delay", json={"target": "kv-s1-r", "delay_ms": 150, "loss_pct": 0}))
    assert data["method"] == "exec" and data["command"] == "tc qdisc replace dev eth0 root netem delay 150ms"
    container = docker_client.containers.items["veckv-kv-s1-r"]
    assert container.exec_calls[-1] == ["tc", "qdisc", "replace", "dev", "eth0", "root", "netem", "delay", "150ms"]
    listed = body(client.get("/api/v1/chaos/containers"))["containers"]
    assert next(c for c in listed if c["node_id"] == "kv-s1-r")["delay_ms"] == 150
    cleared = body(client.post("/api/v1/chaos/delay", json={"target": "kv-s1-r", "delay_ms": 0, "loss_pct": 0}))
    assert cleared["cleared"] is True and container.qdisc is None
    listed = body(client.get("/api/v1/chaos/containers"))["containers"]
    assert next(c for c in listed if c["node_id"] == "kv-s1-r")["delay_ms"] == 0


def test_delay_uses_sidecar_when_target_has_no_tc(client, docker_client):
    data = body(client.post("/api/v1/chaos/delay", json={"target": "vec-s1-r", "delay_ms": 100, "loss_pct": 5}))
    assert data["method"] == "sidecar"
    run = docker_client.containers.runs[-1]
    target = docker_client.containers.items["veckv-vec-s1-r"]
    assert run["network_mode"] == "container:" + target.id and run["cap_add"] == ["NET_ADMIN"]
    assert run["entrypoint"] == ["tc"] and run["image"] == "sha256:veckv-chaos-agent"
    assert target.qdisc[-4:] == ["delay", "100ms", "loss", "5%"]
    # Clearing must also go through the sidecar: a missing tc is not "already clear".
    client.post("/api/v1/chaos/delay", json={"target": "vec-s1-r", "delay_ms": 0, "loss_pct": 0})
    assert target.qdisc is None and len(docker_client.containers.runs) == 2


def test_clear_without_rules_is_idempotent(client):
    response = client.post("/api/v1/chaos/delay", json={"target": "meta-1", "delay_ms": 0, "loss_pct": 0})
    assert response.status_code == 200 and body(response)["cleared"] is True


def test_restart_and_kill_forget_delay(client):
    client.post("/api/v1/chaos/delay", json={"target": "kv-s1-p", "delay_ms": 80, "loss_pct": 0})
    client.post("/api/v1/chaos/restart", json={"target": "kv-s1-p"})
    listed = body(client.get("/api/v1/chaos/containers"))["containers"]
    assert next(c for c in listed if c["node_id"] == "kv-s1-p")["delay_ms"] == 0


def test_delay_dropped_when_container_restarted_outside_agent(client, docker_client):
    client.post("/api/v1/chaos/delay", json={"target": "meta-3", "delay_ms": 50, "loss_pct": 0})
    docker_client.containers.items["veckv-meta-3"].restart()  # e.g. `docker compose restart`
    listed = body(client.get("/api/v1/chaos/containers"))["containers"]
    assert next(c for c in listed if c["node_id"] == "meta-3")["delay_ms"] == 0


def test_delay_validation(client, docker_client):
    assert client.post("/api/v1/chaos/delay", json={"target": "meta-1", "delay_ms": -1}).status_code == 422
    assert client.post("/api/v1/chaos/delay", json={"target": "meta-1", "loss_pct": 101}).status_code == 422
    jitter = client.post("/api/v1/chaos/delay", json={"target": "meta-1", "delay_ms": 10, "jitter_ms": 20})
    assert jitter.status_code == 400
    docker_client.containers.items["veckv-meta-1"].kill()
    stopped = client.post("/api/v1/chaos/delay", json={"target": "meta-1", "delay_ms": 10})
    assert stopped.status_code == 409
    assert client.post("/api/v1/chaos/delay", json={"target": "chaos-agent", "delay_ms": 10}).status_code == 403


# ---------------- misc ----------------
def test_cors_preflight_for_web_console(client):
    response = client.options("/api/v1/chaos/kill", headers={
        "Origin": "http://localhost:3000", "Access-Control-Request-Method": "POST",
        "Access-Control-Request-Headers": "content-type"})
    assert response.status_code == 200 and response.headers["access-control-allow-origin"] in ("*", "http://localhost:3000")
    error = client.post("/api/v1/chaos/kill", json={"target": "nope"}, headers={"Origin": "http://localhost:3000"})
    assert error.headers.get("access-control-allow-origin")


def test_leader_and_events(client):
    assert body(client.get("/api/v1/chaos/leader"))["node_id"] == "meta-2"
    client.post("/api/v1/chaos/kill", json={"target": "kv-s1-p"})
    client.post("/api/v1/chaos/kill", json={"target": "missing"})
    events = body(client.get("/api/v1/chaos/events?limit=10"))["events"]
    assert [e["ok"] for e in events] == [True, False]
    assert events[0]["node_id"] == "kv-s1-p" and events[1]["error"]


def test_tc_arguments():
    assert tc_args("eth0", 0, 0) == ["qdisc", "del", "dev", "eth0", "root"]
    assert tc_args("eth0", 100, 0) == ["qdisc", "replace", "dev", "eth0", "root", "netem", "delay", "100ms"]
    assert tc_args("eth0", 100, 2.5, 10)[-5:] == ["delay", "100ms", "10ms", "loss", "2.5%"]
    assert tc_args("eth1", 0, 1)[-2:] == ["loss", "1%"]


def test_settings_from_env():
    settings = Settings.from_env({"HTTP_ADDR": "0.0.0.0:9000", "GATEWAY_URL": "http://gw:8080/",
                                  "CONTAINER_PREFIX": "veckv-", "META_HTTP_ADDRS": "a:1, b:2"})
    assert settings.http_port == 9000 and settings.gateway_url == "http://gw:8080"
    assert settings.meta_http_addrs == ("a:1", "b:2") and settings.netem_mode == "auto"
