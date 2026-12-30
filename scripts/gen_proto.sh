#!/usr/bin/env bash
# Regenerate gRPC stubs from the frozen contracts in proto/ (maintained by member 6).
#   ./scripts/gen_proto.sh            # Go + Python
#   ./scripts/gen_proto.sh --go       # Go only:     protoc + protoc-gen-go + protoc-gen-go-grpc
#   ./scripts/gen_proto.sh --python   # Python only: pip install grpcio-tools==1.71.0 (bundled protoc)
# Python stubs use flat imports (`import meta_pb2`); consumers put gen/python on sys.path.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TARGET="${1:-all}"
case "$TARGET" in all|--go|--python) ;; *) echo "usage: $0 [--go|--python]" >&2; exit 2 ;; esac

if [[ "$TARGET" != "--python" ]]; then
  for tool in protoc protoc-gen-go protoc-gen-go-grpc; do
    command -v "$tool" >/dev/null || { echo "missing $tool (needed for Go stubs)" >&2; exit 1; }
  done
  mkdir -p "$ROOT/gen/go/metapb" "$ROOT/gen/go/kvpb" "$ROOT/gen/go/vectorpb"
  echo "Generating Go gRPC stubs..."
  for pair in meta:metapb kv:kvpb vector:vectorpb; do
    proto="${pair%%:*}"; pkg="${pair##*:}"
    protoc -I "$ROOT/proto" \
      --go_out="$ROOT/gen/go/$pkg" --go_opt=paths=source_relative \
      --go-grpc_out="$ROOT/gen/go/$pkg" --go-grpc_opt=paths=source_relative \
      "$ROOT/proto/$proto.proto"
  done
fi

if [[ "$TARGET" != "--go" ]]; then
  PYTHON="${PYTHON:-python3}"
  "$PYTHON" -c "import grpc_tools" 2>/dev/null || { echo "missing grpcio-tools: $PYTHON -m pip install grpcio-tools==1.71.0" >&2; exit 1; }
  mkdir -p "$ROOT/gen/python"
  echo "Generating Python gRPC stubs..."
  "$PYTHON" -m grpc_tools.protoc -I "$ROOT/proto" \
    --python_out="$ROOT/gen/python" \
    --grpc_python_out="$ROOT/gen/python" \
    "$ROOT/proto/meta.proto" "$ROOT/proto/kv.proto" "$ROOT/proto/vector.proto"
  touch "$ROOT/gen/python/__init__.py"
fi
echo "Done! Stubs written to gen/."
