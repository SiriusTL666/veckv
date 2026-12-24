#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p "$ROOT/gen/go/metapb" "$ROOT/gen/go/kvpb" "$ROOT/gen/go/vectorpb" "$ROOT/gen/python"

echo "Generating Go gRPC stubs..."
protoc -I "$ROOT/proto" \
  --go_out="$ROOT/gen/go/metapb" --go_opt=paths=source_relative \
  --go-grpc_out="$ROOT/gen/go/metapb" --go-grpc_opt=paths=source_relative \
  "$ROOT/proto/meta.proto"

protoc -I "$ROOT/proto" \
  --go_out="$ROOT/gen/go/kvpb" --go_opt=paths=source_relative \
  --go-grpc_out="$ROOT/gen/go/kvpb" --go-grpc_opt=paths=source_relative \
  "$ROOT/proto/kv.proto"

protoc -I "$ROOT/proto" \
  --go_out="$ROOT/gen/go/vectorpb" --go_opt=paths=source_relative \
  --go-grpc_out="$ROOT/gen/go/vectorpb" --go-grpc_opt=paths=source_relative \
  "$ROOT/proto/vector.proto"

echo "Generating Python gRPC stubs..."
python3 -m grpc_tools.protoc -I "$ROOT/proto" \
  --python_out="$ROOT/gen/python" \
  --grpc_python_out="$ROOT/gen/python" \
  "$ROOT/proto/meta.proto" "$ROOT/proto/kv.proto" "$ROOT/proto/vector.proto"

touch "$ROOT/gen/python/__init__.py"
echo "Done! Stubs written to gen/go and gen/python."
