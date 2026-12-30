#!/usr/bin/env bash
# Unit tests for the chaos agent. Needs no Docker daemon, gateway or teammate service:
# Docker and HTTP peers are replaced by in-memory fakes (tests/conftest.py).
#   ./scripts/test.sh            # inside an active Python 3.11 venv
#   ./scripts/test.sh --docker   # in a throwaway python:3.11 container
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ "${1:-}" == "--docker" ]]; then
  exec docker run --rm -v "$PWD":/src -w /src python:3.11-slim-bookworm \
    sh -c "pip install -q --root-user-action=ignore -r requirements-test.txt && python -m pytest -p no:cacheprovider"
fi
python -m pip install -q -r requirements-test.txt
python -m pytest
