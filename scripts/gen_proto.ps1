# Regenerate gRPC stubs from the frozen contracts in proto/ (maintained by member 6).
#   .\scripts\gen_proto.ps1            # Go + Python
#   .\scripts\gen_proto.ps1 -Go        # Go only:     protoc + protoc-gen-go + protoc-gen-go-grpc
#   .\scripts\gen_proto.ps1 -Python    # Python only: pip install grpcio-tools==1.71.0 (bundled protoc)
param([switch]$Go, [switch]$Python)
$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
$all = -not $Go -and -not $Python

if ($all -or $Go) {
    foreach ($tool in "protoc", "protoc-gen-go", "protoc-gen-go-grpc") {
        if (-not (Get-Command $tool -ErrorAction SilentlyContinue)) { throw "missing $tool (needed for Go stubs)" }
    }
    Write-Host "Generating Go gRPC stubs..."
    foreach ($pair in @(@("meta", "metapb"), @("kv", "kvpb"), @("vector", "vectorpb"))) {
        $out = "$Root\gen\go\$($pair[1])"
        New-Item -ItemType Directory -Force -Path $out | Out-Null
        protoc -I "$Root\proto" `
            --go_out="$out" --go_opt=paths=source_relative `
            --go-grpc_out="$out" --go-grpc_opt=paths=source_relative `
            "$Root\proto\$($pair[0]).proto"
        if ($LASTEXITCODE -ne 0) { throw "protoc failed for $($pair[0]).proto" }
    }
}

if ($all -or $Python) {
    python -c "import grpc_tools" 2>$null
    if ($LASTEXITCODE -ne 0) { throw "missing grpcio-tools: python -m pip install grpcio-tools==1.71.0" }
    New-Item -ItemType Directory -Force -Path "$Root\gen\python" | Out-Null
    Write-Host "Generating Python gRPC stubs..."
    python -m grpc_tools.protoc -I "$Root\proto" `
        --python_out="$Root\gen\python" `
        --grpc_python_out="$Root\gen\python" `
        "$Root\proto\meta.proto" "$Root\proto\kv.proto" "$Root\proto\vector.proto"
    if ($LASTEXITCODE -ne 0) { throw "grpc_tools.protoc failed" }
    New-Item -ItemType File -Force -Path "$Root\gen\python\__init__.py" | Out-Null
}
Write-Host "Done! Stubs written to gen/."
