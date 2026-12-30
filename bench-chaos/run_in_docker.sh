#!/usr/bin/env bash
# Run any bench-chaos command inside the runner image on a Linux Docker host, e.g.
#   ./run_in_docker.sh python seed_dataset.py
#   ./run_in_docker.sh python run_chaos_suite.py
#   ./run_in_docker.sh python run_benchmarks.py --only consistency
# The repo is mounted at the same absolute path so `docker compose` resolves build contexts on the host,
# and --network host makes the published ports (localhost:8080/8090/...) reachable.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(dirname "$HERE")"
docker build -q -t veckv-bench-runner "$HERE" >/dev/null
exec docker run --rm --network host \
  -v /var/run/docker.sock:/var/run/docker.sock \
  -v "$REPO":"$REPO" -w "$HERE" \
  -e COMPOSE_EXTRA_FILES -e GATEWAY_URL -e CHAOS_URL -e ADDRESS_MODE -e CLUSTER_HOST \
  veckv-bench-runner "$@"
