#!/usr/bin/env bash
# Real-Docker smoke test of the chaos agent. Uses only throwaway containers named
# `veckvsmoke-*` (no teammate service, no compose cluster) and checks, end to end:
#   containers listing, kill, restart + wait, netem via `tc` inside the target (exec path),
#   netem via a helper sidecar for a target without `tc`, and that the delay is really felt.
# Usage: ./scripts/smoke_docker.sh   (needs docker, curl, python3 on the host)
set -euo pipefail
cd "$(dirname "$0")/.."

P=veckvsmoke-
NET=veckvsmoke-net
IMG=veckv-chaos-agent:smoke
PORT=${SMOKE_PORT:-18090}
TC_PORT=$((PORT + 1))
NOTC_PORT=$((PORT + 2))
API=http://127.0.0.1:$PORT

cleanup() {
  docker rm -f "${P}chaos-agent" "${P}with-tc" "${P}no-tc" >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

post() { curl -s -X POST "$API/api/v1/chaos/$1" -H 'Content-Type: application/json' -d "$2"; }
field() { python3 -c "import json,sys; d=json.load(sys.stdin); print($1)"; }
check() { if [[ "$2" == "$3" ]]; then echo "  ok   $1 = $2"; else echo "  FAIL $1: got '$2', want '$3'"; exit 1; fi; }
rtt() { curl -s -o /dev/null -w '%{time_total}' "http://127.0.0.1:$1/"; }

echo "[1/6] build image and start throwaway containers"
docker build -q -t "$IMG" . >/dev/null
docker network create "$NET" >/dev/null
# with-tc: the agent image itself ships iproute2. no-tc: plain python image has no `tc`.
docker run -d --name "${P}with-tc" --network "$NET" --cap-add NET_ADMIN -p "127.0.0.1:$TC_PORT:8000" \
  "$IMG" python -m http.server 8000 >/dev/null
docker run -d --name "${P}no-tc" --network "$NET" -p "127.0.0.1:$NOTC_PORT:8000" \
  python:3.11-slim-bookworm python -m http.server 8000 >/dev/null
docker run -d --name "${P}chaos-agent" --network "$NET" -p "127.0.0.1:$PORT:8090" \
  -v /var/run/docker.sock:/var/run/docker.sock -e CONTAINER_PREFIX="$P" \
  -e GATEWAY_URL=http://127.0.0.1:9 -e META_HTTP_ADDRS=127.0.0.1:9 "$IMG" >/dev/null
for _ in $(seq 1 50); do curl -fs "$API/health" >/dev/null && break; sleep 0.2; done

echo "[2/6] health and listing"
check health.role "$(curl -s "$API/health" | field 'd["role"]')" controller
check health.docker "$(curl -s "$API/health" | field 'd["docker"]')" connected
check listed "$(curl -s "$API/api/v1/chaos/containers" | field '",".join(sorted(c["node_id"] for c in d["containers"]))')" \
  "chaos-agent,no-tc,with-tc"

echo "[3/6] netem inside the target (exec) and the delay is real"
base=$(rtt "$TC_PORT")
check method "$(post delay '{"target":"with-tc","delay_ms":200,"loss_pct":0}' | field 'd["method"]')" exec
slow=$(rtt "$TC_PORT")
check "rtt grew by >=0.18s ($base -> $slow)" "$(python3 -c "print($slow-$base>=0.18)")" True
check listed.delay "$(curl -s "$API/api/v1/chaos/containers" | field '[c["delay_ms"] for c in d["containers"] if c["node_id"]=="with-tc"][0]')" 200.0
post delay '{"target":"with-tc","delay_ms":0,"loss_pct":0}' >/dev/null
check "rtt back to normal" "$(python3 -c "print($(rtt "$TC_PORT")<0.15)")" True

echo "[4/6] netem through the helper sidecar for a target without tc"
check method "$(post delay '{"target":"no-tc","delay_ms":200,"loss_pct":0}' | field 'd["method"]')" sidecar
check "rtt grew (sidecar)" "$(python3 -c "print($(rtt "$NOTC_PORT")>=0.18)")" True
check cleared "$(post delay '{"target":"no-tc","delay_ms":0,"loss_pct":0}' | field 'd["cleared"]')" True
check "rtt back to normal (sidecar)" "$(python3 -c "print($(rtt "$NOTC_PORT")<0.15)")" True

echo "[5/6] kill, restart, and the delay does not survive a restart"
post delay '{"target":"no-tc","delay_ms":300,"loss_pct":0}' >/dev/null
check kill "$(post kill '{"target":"no-tc"}' | field 'd["previous_status"]')" running
check state "$(docker inspect -f '{{.State.Status}}' "${P}no-tc")" exited
check kill.again.status "$(curl -s -o /dev/null -w '%{http_code}' -X POST "$API/api/v1/chaos/kill" \
  -H 'Content-Type: application/json' -d '{"target":"no-tc"}')" 409
check restart.ready "$(post restart '{"target":"all"}' | field 'd["ready"]')" True
check state "$(docker inspect -f '{{.State.Status}}' "${P}no-tc")" running
check listed.delay.after.restart "$(curl -s "$API/api/v1/chaos/containers" | field '[c["delay_ms"] for c in d["containers"] if c["node_id"]=="no-tc"][0]')" 0

echo "[6/6] guard rails"
check self.protected "$(curl -s -o /dev/null -w '%{http_code}' -X POST "$API/api/v1/chaos/kill" \
  -H 'Content-Type: application/json' -d '{"target":"chaos-agent"}')" 403
check outside.prefix "$(curl -s -o /dev/null -w '%{http_code}' -X POST "$API/api/v1/chaos/kill" \
  -H 'Content-Type: application/json' -d '{"target":"redis"}')" 404
check no.leader "$(curl -s -o /dev/null -w '%{http_code}' -X POST "$API/api/v1/chaos/kill" \
  -H 'Content-Type: application/json' -d '{"target":"raft-leader"}')" 409
echo "chaos-agent docker smoke test passed"
