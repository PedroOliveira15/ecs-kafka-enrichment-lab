#Requires -Version 7.4
param(
    [ValidateRange(1, 10)][int]$Pairs = 3,
    [switch]$SkipBuild,
    [string]$Python = ($IsWindows ? 'python' : 'python3')
)

Set-StrictMode -Version 3.0
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true

. "$PSScriptRoot/failover-shared.ps1"
$endpoint = Get-LocalDockerEndpoint
& $Python -B -c 'import sys; sys.exit(0 if sys.version_info >= (3, 10) else 1)'
$previous = $env:LAB_DB_PASSWORD
Push-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)
try {
    if (-not $SkipBuild) { mvn -B -ntp -C "-DfailIfNoTests=true" clean verify }
    $classes = (Resolve-Path -LiteralPath 'target/test-classes').Path
    $runs = @()
    # A failed rerun cannot leave an earlier successful sample in place.
    '{"schema":1,"runs":[]}' | Set-Content -LiteralPath target/failover.json -Encoding utf8NoBOM
    . ./scripts/worker-package.ps1
    Test-WorkerPackage
    foreach ($pair in 1..$Pairs) {
        foreach ($mode in 'control','crash') { $runs += Invoke-FailoverRound $pair $mode }
        [ordered]@{ schema = 1; runs = $runs } | ConvertTo-Json -Depth 8 |
            Set-Content -LiteralPath target/failover.json -Encoding utf8NoBOM
        & $Python -B scripts/check_failover.py target/failover.json --pairs $pair
    }
} finally {
    $env:LAB_DB_PASSWORD = $previous
    Pop-Location
}
