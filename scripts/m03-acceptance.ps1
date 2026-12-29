# Windows PowerShell 5.1 / PowerShell 7. Only independent frozen input files.
[CmdletBinding()]
param(
    [Parameter(Mandatory=$true)][string]$Archive,
    [Parameter(Mandatory=$true)][string]$Runtime,
    [string]$Receipts,
    [string]$Base,
    [string]$ExistingDirectory,
    [string]$OutputRoot = "audit-output",
    [switch]$PreflightOnly,
    [switch]$DiagnosticsOnly,
    [switch]$FrozenInputsConfirmed
)
$ErrorActionPreference = "Stop"
if (-not $FrozenInputsConfirmed) { throw "Confirm frozen snapshots. Never pass an active runtime." }
$Archive = (Resolve-Path -LiteralPath $Archive).Path
$Runtime = (Resolve-Path -LiteralPath $Runtime).Path
if ($Archive -eq $Runtime) { throw "Archive and runtime must differ" }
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
if ($ExistingDirectory) {
    if ($Base -or $PreflightOnly) { throw "ExistingDirectory cannot be used with Base or PreflightOnly" }
    $dir = (Resolve-Path -LiteralPath $ExistingDirectory).Path
    foreach ($name in @("research.db","research.db.recheck.db","commit.txt")) {
        if (-not (Test-Path -LiteralPath (Join-Path $dir $name) -PathType Leaf)) { throw "Missing $name. No rebuild started." }
    }
} else {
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
}
$lock = [System.IO.File]::Open((Join-Path $dir "run.lock"),'OpenOrCreate','ReadWrite','None')
try {
    Write-Host "Audit directory: $dir"
    $exe = Join-Path $dir "m03audit.exe"
    $out = Join-Path $dir "research.db"
    $stamp = [DateTime]::UtcNow.ToString("yyyyMMddTHHmmssfffZ")
    if ($ExistingDirectory) {
        Write-Host "Report recovery only. Checking existing publications and frozen inputs."
        $exe = Join-Path $dir "review-$stamp.exe"
        $commit | Set-Content -LiteralPath (Join-Path $dir "review-$stamp.commit.txt")
    } else {
        $commit | Set-Content -LiteralPath (Join-Path $dir "commit.txt")
    }
    go build -buildvcs=false -o $exe ./cmd/m03audit
    if ($LASTEXITCODE -ne 0) { throw "CLI build failed" }
    if (-not $ExistingDirectory) {
        $check = Join-Path $dir "preflight.json"
        & $exe preflight -archive $Archive -runtime $Runtime | Set-Content -LiteralPath $check -Encoding UTF8
        if ($LASTEXITCODE -ne 0) { throw "M03 snapshot check failed" }
        $pre = Get-Content -LiteralPath $check -Raw -Encoding UTF8 | ConvertFrom-Json
        Get-Content -LiteralPath $check -Raw -Encoding UTF8
        if (-not $pre.seed_matched -or ($pre.blockers.Count -gt 0 -and -not $DiagnosticsOnly)) {
            Write-Warning "M03_BLOCKED: input coverage or seed mismatch. No full build started."
            exit 2
        }
        if ($PreflightOnly) { Write-Host "Preflight only. No acceptance performed."; exit 0 }
        go test -count=1 ./... | Tee-Object -FilePath (Join-Path $dir "test.txt")
        if ($LASTEXITCODE -ne 0) { throw "go test failed" }
        go vet ./...
        if ($LASTEXITCODE -ne 0) { throw "go vet failed" }
        go build -buildvcs=false ./...
        if ($LASTEXITCODE -ne 0) { throw "go build failed" }
    }
    $params = @("accept","-archive",$Archive,"-runtime",$Runtime,"-out",$out)
    if ($Base) { $params += @("-base",$Base) }
    if ($Receipts) { $params += @("-receipts",$Receipts) }
    if ($ExistingDirectory) { $params += "-existing-only" }
    $json = Join-Path $dir "accept-$stamp.json"
    Write-Host "Progress: UTC and Beijing time. If interrupted, rerun this command with the same inputs."
    & $exe @params -report $json
    if ($LASTEXITCODE -ne 0) { throw "M03 processing failed; keep this directory for diagnosis/resume." }
    $a = Get-Content -LiteralPath $json -Raw -Encoding UTF8 | ConvertFrom-Json
    if (-not ($a.complete -and $a.rebuild_verified -and $a.mode -eq "retrospective")) { throw "Rebuild verification failed" }
    $a | Select-Object version,publication,digest,complete,rebuild_verified,counts,coverage,quality,runtime_first_observed_versions,decision_blockers,replay_events,replay_excluded,prefix_checked,blockers,data_eligible_for_review,eligible_for_review | ConvertTo-Json -Depth 6
    Write-Host "Local evidence report: $json"
    if ($DiagnosticsOnly -or -not $a.data_eligible_for_review -or ($Receipts -and -not $a.eligible_for_review)) {
        Write-Warning "M03_BLOCKED. Review blockers. Do not close #4 or fabricate receipts."
        exit 2
    }
    if ($a.decision_blockers.Count -gt 0) {
        Write-Warning "FOLLOW_REPLAY_BLOCKED. Unknown availability cannot be used for trading or backtests."
    }
    Write-Host "M03_DATA_READY_FOR_REVIEW. Verify source samples, gaps and timestamps before sign-off."
} finally { $lock.Dispose() }
