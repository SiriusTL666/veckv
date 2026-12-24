$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
New-Item -ItemType Directory -Force -Path "$Root\gen\go\metapb", "$Root\gen\go\kvpb", "$Root\gen\go\vectorpb", "$Root\gen\python" | Out-Null

Write-Host "Generating Go gRPC stubs..."
protoc -I "$Root\proto" `
  --go_out="$Root\gen\go\metapb" --go_opt=paths=source_relative `
  --go-grpc_out="$Root\gen\go\metapb" --go-grpc_opt=paths=source_relative `
  "$Root\proto\meta.proto"

protoc -I "$Root\proto" `
  --go_out="$Root\gen\go\kvpb" --go_opt=paths=source_relative `
  --go-grpc_out="$Root\gen\go\kvpb" --go-grpc_opt=paths=source_relative `
  "$Root\proto\kv.proto"

protoc -I "$Root\proto" `
  --go_out="$Root\gen\go\vectorpb" --go_opt=paths=source_relative `
  --go-grpc_out="$Root\gen\go\vectorpb" --go-grpc_opt=paths=source_relative `
  "$Root\proto\vector.proto"

Write-Host "Generating Python gRPC stubs..."
python -m grpc_tools.protoc -I "$Root\proto" `
  --python_out="$Root\gen\python" `
  --grpc_python_out="$Root\gen\python" `
  "$Root\proto\meta.proto" "$Root\proto\kv.proto" "$Root\proto\vector.proto"

New-Item -ItemType File -Force -Path "$Root\gen\python\__init__.py" | Out-Null
Write-Host "Done! Stubs written to gen/go and gen/python."
