# Product 1.0 synthetic and engineering acceptance only, not D10 real data.
$ErrorActionPreference = 'Stop'
Push-Location (Split-Path -Parent $PSScriptRoot)
try {
    git log -1 --oneline
    if ($LASTEXITCODE -ne 0) { throw 'Unable to identify commit' }
    go mod verify
    if ($LASTEXITCODE -ne 0) { throw 'Dependency verification failed' }
    go test -mod=readonly -count=1 -cover ./...
    if ($LASTEXITCODE -ne 0) { throw 'Go tests failed' }
    go vet -mod=readonly ./...
    if ($LASTEXITCODE -ne 0) { throw 'Go vet failed' }
    go build -mod=readonly ./...
    if ($LASTEXITCODE -ne 0) { throw 'Go build failed' }
    git diff --check
    if ($LASTEXITCODE -ne 0) { throw 'Whitespace check failed' }
    Write-Host 'M06 engineering checks: PASS'
    Write-Host 'M03/M04 approved publication and D10 real acceptance: NOT_READY'
    Write-Host 'No network collection, business DB write, live notification or real order was started.'
} finally {
    Pop-Location
}
