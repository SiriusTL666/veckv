<#
.SYNOPSIS
  Starts a local 3-node meta-raft cluster (meta-1/2/3 on ports 5001-5003, HTTP 5101-5103)
  without requiring Docker, for quick standalone testing and live defense demos.
.EXAMPLE
  .\services\meta-raft\scripts\run_local_3nodes.ps1
#>
$ErrorActionPreference = "Stop"
$RepoRoot = (Resolve-Path "$PSScriptRoot\..\..\..").Path
Set-Location $RepoRoot

New-Item -ItemType Directory -Force -Path "$RepoRoot\bin", "$RepoRoot\data\meta-1", "$RepoRoot\data\meta-2", "$RepoRoot\data\meta-3" | Out-Null

Write-Host "Building meta-raft and meta-ctl..."
go build -o "$RepoRoot\bin\meta-raft.exe" ./services/meta-raft/cmd/meta-raft
go build -o "$RepoRoot\bin\meta-ctl.exe" ./services/meta-raft/cmd/meta-ctl

$peers = "meta-1=127.0.0.1:5001,meta-2=127.0.0.1:5002,meta-3=127.0.0.1:5003"
$nodes = @(
  @{ Id="meta-1"; Grpc="127.0.0.1:5001"; Http="127.0.0.1:5101" },
  @{ Id="meta-2"; Grpc="127.0.0.1:5002"; Http="127.0.0.1:5102" },
  @{ Id="meta-3"; Grpc="127.0.0.1:5003"; Http="127.0.0.1:5103" }
)

$procs = @()
try {
  foreach ($n in $nodes) {
    $env:NODE_ID = $n.Id
    $env:GRPC_ADDR = $n.Grpc
    $env:ADVERTISE_ADDR = $n.Grpc
    $env:HTTP_ADDR = $n.Http
    $env:PEERS = $peers
    $env:DATA_DIR = "$RepoRoot\data\$($n.Id)"
    $p = Start-Process -FilePath "$RepoRoot\bin\meta-raft.exe" -NoNewWindow -PassThru
    $procs += $p
    Write-Host "Started $($n.Id) (PID=$($p.Id), gRPC=$($n.Grpc), HTTP=$($n.Http))"
  }

  Start-Sleep -Seconds 2
  Write-Host "`n=== Initial Raft Cluster Status ==="
  & "$RepoRoot\bin\meta-ctl.exe" status
  Write-Host "`nTry in another terminal:"
  Write-Host "  .\bin\meta-ctl.exe status"
  Write-Host "  .\bin\meta-ctl.exe put demo/key hello-raft"
  Write-Host "  .\bin\meta-ctl.exe get demo/key"
  Write-Host "  Stop-Process -Id <LeaderPID>   # Simulate Leader crash!"
  Write-Host "`nPress Ctrl+C to stop all 3 nodes."
  Wait-Process -Id ($procs | ForEach-Object { $_.Id })
} finally {
  foreach ($p in $procs) {
    if (-not $p.HasExited) { Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue }
  }
}
