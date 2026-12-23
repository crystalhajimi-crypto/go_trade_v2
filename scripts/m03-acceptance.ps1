# Windows PowerShell 5.1 / PowerShell 7. Only independent frozen input files.
[CmdletBinding()]
param(
    [Parameter(Mandatory=$true)][string]$Archive,
    [Parameter(Mandatory=$true)][string]$Runtime,
    [string]$Receipts,
    [string]$Base,
    [string]$OutputRoot = "audit-output",
    [switch]$DiagnosticsOnly,
    [switch]$FrozenInputsConfirmed
)
$ErrorActionPreference = "Stop"
if (-not $FrozenInputsConfirmed) { throw "Confirm frozen snapshots. Never pass an active runtime." }
$Archive = (Resolve-Path -LiteralPath $Archive).Path
$Runtime = (Resolve-Path -LiteralPath $Runtime).Path
if ($Archive -eq $Runtime) { throw "Archive and runtime must differ" }
if (-not $Receipts -and -not $DiagnosticsOnly) {
    Write-Warning "M03_BLOCKED: no verified decision-time receipts. No build started. Use -DiagnosticsOnly for retrospective checks only."
    exit 2
}
if ($Receipts) { $Receipts = (Resolve-Path -LiteralPath $Receipts).Path }
if ($Base) { $Base = (Resolve-Path -LiteralPath $Base).Path }
foreach ($path in @($Archive,$Runtime)) {
    foreach ($suffix in @("-wal", "-shm", "-journal")) {
        if (Test-Path -LiteralPath ($path + $suffix)) { throw "SQLite sidecar present: $path$suffix" }
    }
}
$repo = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
Set-Location $repo
$branch = git branch --show-current
if ($LASTEXITCODE -ne 0 -or $branch -notlike "feature/m03-*") { throw "Run in M03 worktree" }
$commit = git rev-parse HEAD
if ($LASTEXITCODE -ne 0) { throw "Unable to identify commit" }
$dirty = git status --porcelain --untracked-files=normal
if ($LASTEXITCODE -ne 0 -or $dirty) { throw "Check worktree changes before recording acceptance" }
$identity = @($commit)
foreach ($path in @($Archive,$Runtime)) {
    $item = Get-Item -LiteralPath $path
    $identity += @($item.FullName,$item.Length,$item.LastWriteTimeUtc.Ticks)
}
$hasher = [System.Security.Cryptography.SHA256]::Create()
try {
    $hash = $hasher.ComputeHash([System.Text.Encoding]::UTF8.GetBytes(($identity -join "|")))
    $key = [BitConverter]::ToString($hash).Replace("-","").Substring(0,20)
} finally { $hasher.Dispose() }
$dir = (New-Item -ItemType Directory -Force -Path (Join-Path $OutputRoot "m03-v33-$key")).FullName
$lock = [System.IO.File]::Open((Join-Path $dir "run.lock"),'OpenOrCreate','ReadWrite','None')
try {
    Write-Host "Audit directory: $dir"
    $exe = Join-Path $dir "m03audit.exe"
    $out = Join-Path $dir "research.db"
    $commit | Set-Content -LiteralPath (Join-Path $dir "commit.txt")
    go test -count=1 ./... | Tee-Object -FilePath (Join-Path $dir "test.txt")
    if ($LASTEXITCODE -ne 0) { throw "go test failed" }
    go vet ./...
    if ($LASTEXITCODE -ne 0) { throw "go vet failed" }
    go build -buildvcs=false ./...
    if ($LASTEXITCODE -ne 0) { throw "go build failed" }
    go build -buildvcs=false -o $exe ./cmd/m03audit
    if ($LASTEXITCODE -ne 0) { throw "CLI build failed" }
    $params = @("accept","-archive",$Archive,"-runtime",$Runtime,"-out",$out)
    if ($Base) { $params += @("-base",$Base) }
    if ($Receipts) { $params += @("-receipts",$Receipts) }
    $stamp = [DateTime]::UtcNow.ToString("yyyyMMddTHHmmssfffZ")
    $json = Join-Path $dir "accept-$stamp.json"
    Write-Host "Progress: UTC and Beijing time. If interrupted, rerun this command with the same inputs."
    & $exe @params | Set-Content -Encoding UTF8 -LiteralPath $json
    if ($LASTEXITCODE -ne 0) { throw "M03 processing failed; keep this directory for diagnosis/resume." }
    $a = Get-Content -LiteralPath $json -Raw -Encoding UTF8 | ConvertFrom-Json
    if (-not ($a.complete -and $a.rebuild_verified -and $a.mode -eq "retrospective")) { throw "Rebuild verification failed" }
    $a | Select-Object version,publication,digest,complete,rebuild_verified,counts,coverage,quality,replay_events,replay_excluded,prefix_checked,blockers,eligible_for_review | ConvertTo-Json -Depth 6
    Write-Host "Local evidence report: $json"
    if ($DiagnosticsOnly -or -not $a.eligible_for_review) {
        Write-Warning "M03_BLOCKED. Review blockers. Do not close #4 or fabricate receipts."
        exit 2
    }
    Write-Host "M03_READY_FOR_REVIEW. Verify source samples and receipt provenance before sign-off."
} finally { $lock.Dispose() }
