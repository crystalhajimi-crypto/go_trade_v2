# Run only with static M01 snapshots; never pass an active runtime.
[CmdletBinding()]
param(
    [string]$Archive,
    [string]$Runtime,
    [string]$OutputRoot = "audit-output",
    [switch]$FrozenInputsConfirmed
)
$ErrorActionPreference = "Stop"
if (-not $FrozenInputsConfirmed) { throw "Confirm the inputs are independent frozen snapshots (not an active database)." }
if (-not $Archive -and -not $Runtime) { throw "Provide -Archive and/or -Runtime." }
if ($Archive) { $Archive = (Resolve-Path -LiteralPath $Archive).Path }
if ($Runtime) { $Runtime = (Resolve-Path -LiteralPath $Runtime).Path }
$inputs = @($Archive, $Runtime) | Where-Object { $_ }
foreach ($path in $inputs) {
    foreach ($suffix in @("-wal", "-shm", "-journal")) {
        if (Test-Path -LiteralPath ($path + $suffix)) { throw "SQLite sidecar present: $path$suffix" }
    }
}
$repo = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
Set-Location $repo
$branch = git branch --show-current
if ($LASTEXITCODE -ne 0 -or $branch -notlike "feature/m03-*") { throw "Run in the independent M03 worktree." }
$stamp = [DateTime]::UtcNow.ToString("yyyyMMdd-HHmmssfff")
$dir = (New-Item -ItemType Directory -Path (Join-Path $OutputRoot "m03-$stamp")).FullName
$exe = Join-Path $dir "m03audit.exe"
$out = Join-Path $dir "research.db"
git log -1 --oneline | Tee-Object -FilePath (Join-Path $dir "commit.txt")
if ($LASTEXITCODE -ne 0) { throw "git log failed" }
go test ./... | Tee-Object -FilePath (Join-Path $dir "test.txt")
if ($LASTEXITCODE -ne 0) { throw "go test failed" }
go vet ./...
if ($LASTEXITCODE -ne 0) { throw "go vet failed" }
go build -buildvcs=false ./...
if ($LASTEXITCODE -ne 0) { throw "go build failed" }
go build -buildvcs=false -o $exe ./cmd/m03audit
if ($LASTEXITCODE -ne 0) { throw "m03audit build failed" }

$sourceArgs = @()
if ($Archive) { $sourceArgs += @("-archive", $Archive) }
if ($Runtime) { $sourceArgs += @("-runtime", $Runtime) }
& $exe build @sourceArgs -out $out | Tee-Object -FilePath (Join-Path $dir "build.json")
if ($LASTEXITCODE -ne 0) { throw "M03 publication failed" }
& $exe inspect -out $out | Tee-Object -FilePath (Join-Path $dir "inspect.json")
if ($LASTEXITCODE -ne 0) { throw "M03 inspect failed" }
& $exe audit @sourceArgs -out $out | Tee-Object -FilePath (Join-Path $dir "audit.json")
if ($LASTEXITCODE -ne 0) { throw "M03 independent rebuild failed" }
$b = Get-Content -LiteralPath (Join-Path $dir "build.json") -Raw | ConvertFrom-Json
$i = Get-Content -LiteralPath (Join-Path $dir "inspect.json") -Raw | ConvertFrom-Json
$a = Get-Content -LiteralPath (Join-Path $dir "audit.json") -Raw | ConvertFrom-Json
if (-not ($b.complete -and $i.complete -and $a.complete -and $a.rebuild_verified -and
    $b.digest -eq $i.digest -and $i.digest -eq $a.digest -and
    $b.publication -eq $i.publication -and $i.publication -eq $a.publication -and
    $a.mode -eq "retrospective" -and -not $a.real_acceptance)) { throw "Unexpected reconciliation report" }
"SNAPSHOT_REBUILD_OK; review quality/coverage and real D3-D6 separately. Output: $dir"
