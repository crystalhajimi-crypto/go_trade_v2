# M02 only. Offline by default. The caller must confirm a safe shared-IP
# testing window before enabling real public requests. Never retries a failure.
param([switch]$SharedBudgetConfirmed)
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
Push-Location $root
try {
    $branch = git branch --show-current
    if ($LASTEXITCODE -ne 0 -or $branch -ne 'feature/m02-probe-v2.1') {
        throw 'Run this only from the independent M02 worktree on feature/m02-probe-v2.1.'
    }
    $stamp = (Get-Date).ToUniversalTime().ToString('yyyyMMddTHHmmssfffZ')
    $audit = Join-Path $root "audit-output/m02-special-$stamp"
    New-Item -ItemType Directory -Path $audit, (Join-Path $root 'bin') -Force | Out-Null
    $summary = Join-Path $audit 'summary.txt'
    $head = git rev-parse HEAD
    if ($LASTEXITCODE -ne 0) { throw 'Cannot identify M02 commit.' }
    "HEAD=$head UTC=$stamp" | Set-Content -Encoding UTF8 $summary
    Write-Host "Audit directory: $audit"

    function Note([string]$Message) {
        $Message | Add-Content -Encoding UTF8 $summary
        Write-Host $Message
    }
    function Run-Go([string[]]$GoArgs) {
        & go @GoArgs
        $exit = $LASTEXITCODE
        if ($exit -ne 0) { throw "go $($GoArgs -join ' ') exited $exit" }
    }
    function Run-Report([string]$Name, [string]$Exe, [string[]]$CommandArgs) {
        $json = Join-Path $audit "$Name.json"
        $errLog = Join-Path $audit "$Name.stderr.log"
        Write-Host "Running $Name; stderr log: $errLog"
        # Direct child stdout/stderr and exit code, not a go run compiler.
        $p = Start-Process -FilePath $Exe -ArgumentList $CommandArgs -WorkingDirectory $root -NoNewWindow -Wait -PassThru -RedirectStandardOutput $json -RedirectStandardError $errLog
        $p.Refresh()
        $exit = $p.ExitCode
        Note "$Name exit=$exit"
        Get-Content $json -Encoding UTF8 | Out-Host
        if ($exit -ne 0) {
            Get-Content $errLog -Encoding UTF8 | Out-Host
            throw "$Name failed; stop all remaining requests. Do not automatically retry."
        }
        $report = Get-Content $json -Encoding UTF8 -Raw | ConvertFrom-Json
        # Keep request launches spaced even across independent CLI processes.
        Start-Sleep -Seconds 5
        return $report
    }
    function Check-History($Report, [string]$Dataset, [string]$Source) {
        if ($Report.request.dataset -ne $Dataset -or $Report.request.source -ne $Source -or
            $Report.request.source_identifier -ne 'BTCUSDT' -or @($Report.parts).Count -ne 1 -or
            -not $Report.temp_clean -or $Report.requests -le 0 -or $Report.emitted_rows -le 0) {
            throw "$Dataset/$Source missing verified range, rows or clean scratch"
        }
        $part = $Report.parts[0]
        if ($part.gap_count -ne 0 -or $part.emitted_rows -ne $Report.emitted_rows -or
            $part.sha256 -notmatch '^[a-f0-9]{64}$') { throw "$Dataset/$Source gap or invalid manifest" }
        if ($Source -eq 'archive' -and (-not $part.checksum_verified -or -not $part.crc_verified)) {
            throw "$Dataset archive checksum/CRC not verified"
        }
        if ($Dataset -eq 'agg_trades') {
            if ($Report.status -ne 'observed' -or $part.status -ne 'observed') { throw 'Aggregate archive is not observed' }
        } elseif ($Report.status -ne 'complete' -or $part.status -ne 'complete' -or
                  $Report.emitted_rows -ne 1440 -or $part.expected_rows -ne 1440 -or
                  $Report.normalized_format -ne 'm02-normalized-1m-v1' -or
                  $Report.normalized_sha256 -notmatch '^[a-f0-9]{64}$') {
            throw "$Dataset/$Source incomplete one-day normalized coverage"
        }
    }

    Run-Go @('test','-mod=readonly','./...')
    Run-Go @('vet','-mod=readonly','./...')
    Run-Go @('build','-mod=readonly','./...')
    Run-Go @('test','-mod=readonly','./internal/market','-count=3','-run','TestL2LiveSharedStreamBackfillAndRESTRelease|TestIntegratedSharedRoutesRecoveryAndGlobalProtection|TestClockGateProtectionInterruptsDelayedFrame|TestClockGateQueueOverflowFailsClosed|TestL3DepthBridgeSequenceAndCoverage|TestHistoryLeaseLiveAndOrphanRecovery')
    $engine = Join-Path $root 'bin/marketengine.exe'
    $history = Join-Path $root 'bin/markethistory.exe'
    Run-Go @('build','-mod=readonly','-o',$engine,'./cmd/marketengine')
    Run-Go @('build','-mod=readonly','-o',$history,'./cmd/markethistory')
    Note 'PASS offline test/vet/build and controlled mock recovery (not a real exchange reconnect).'
    if (-not $SharedBudgetConfirmed) {
        Note 'PENDING live tests: rerun with -SharedBudgetConfirmed only after shared IP budget and protection state are confirmed.'
        return
    }

    $stats = Run-Report 'statistics' $engine @('-live','-symbols','BTCUSDT','-stats','-duration','180s','-heartbeat','10s')
    if ($stats.status -ne 'samples_observed' -or -not $stats.live -or -not $stats.requested_statistics -or
        -not $stats.observation.last_complete -or $stats.observation.complete_samples -le 0 -or
        $stats.observation.termination -ne 'duration_elapsed' -or -not $stats.observation.shutdown_clean -or
        $stats.l2_final.protection_stops -ne 0 -or @($stats.l2_last_observed.targets).Count -ne 1) {
        throw 'Statistics observation incomplete or unclean; no further network requests.'
    }
    $target = $stats.l2_last_observed.targets[0]
    foreach ($dataset in @('open_interest','open_interest_hist','global_account_ratio','top_account_ratio','top_position_ratio','taker_ratio','basis','funding_history')) {
        if ($target.symbol -ne 'BTCUSDT' -or $target.stats_quality.$dataset -ne 'known' -or $target.stats_rows.$dataset -le 0) {
            throw "Statistics not verified: $dataset"
        }
    }
    Note 'PASS all eight live BTCUSDT statistics observed.'
    # A planned idle interval after SUCCESS, never after a protective stop.
    Start-Sleep -Seconds 60

    foreach ($dataset in @('trade_klines','mark_klines','index_klines')) {
        $common = @('-fetch','-symbol','BTCUSDT','-dataset',$dataset,'-start','2026-12-14','-end','2026-12-15','-duration','5m')
        $archive = Run-Report "$dataset-archive" $history ($common + @('-source','archive'))
        Check-History $archive $dataset 'archive'
        $rest = Run-Report "$dataset-rest" $history ($common + @('-source','rest'))
        Check-History $rest $dataset 'rest'
        if ($archive.request.start -ne $rest.request.start -or $archive.request.end_exclusive -ne $rest.request.end_exclusive -or
            $archive.normalized_sha256 -cne $rest.normalized_sha256) {
            throw "$dataset archive/REST values differ; preserve both manifests, do not retry."
        }
        Note "PASS $dataset 1440 normalized rows match: $($archive.normalized_sha256)"
    }
    $agg = Run-Report 'agg_trades-archive' $history @('-fetch','-symbol','BTCUSDT','-dataset','agg_trades','-source','archive','-start','2026-12-14','-end','2026-12-15','-duration','5m')
    Check-History $agg 'agg_trades' 'archive'
    Note "PASS aggregate archive verified; observed rows=$($agg.emitted_rows); not proof of exhaustive trade coverage."
    Note 'SPECIAL_BATCH_OK; submit full evidence. Real reconnect evidence and 24h stability/coordination remain pending. Not D8 acceptance.'
} catch {
    if ($summary) { "FAIL: $($_.Exception.Message)" | Add-Content -Encoding UTF8 $summary }
    throw
} finally {
    Pop-Location
}
