#Requires -Version 7.4
param(
    [ValidateRange(1, 3)][int]$Pairs = 3,
    [switch]$SkipBuild,
    [string]$Python = ($IsWindows ? 'python' : 'python3')
)

Set-StrictMode -Version 3.0
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true

. "$PSScriptRoot/failover-shared.ps1"
$previous = $env:LAB_DB_PASSWORD
Push-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)
try {
    # Invalidate any previous result before preflight. Only a fully verified series gets the final name.
    $result = Join-Path (Get-Location).Path 'target/continuous.json'
    $candidate = Join-Path (Get-Location).Path 'target/continuous.candidate.json'
    if ([IO.File]::Exists($result)) { [IO.File]::Move($result, $candidate, $true) }
    $endpoint = Get-LocalDockerEndpoint
    & $Python -B -c 'import sys; sys.exit(0 if sys.version_info >= (3, 10) else 1)'
    if (-not $SkipBuild) { mvn -B -ntp -C "-DfailIfNoTests=true" verify }
    $classes = (Resolve-Path -LiteralPath 'target/test-classes').Path
    $runs = @()
    . ./scripts/worker-package.ps1
    Test-WorkerPackage
    foreach ($pair in 1..$Pairs) {
        $control = Invoke-FailoverRound $pair control -Continuous
        [ordered]@{ schema = 1; runs = @($control) } | ConvertTo-Json -Depth 8 -Compress |
            Set-Content -LiteralPath target/continuous-control.json -Encoding utf8NoBOM
        # Verify the healthy workers can sustain the offered schedule before permitting a crash.
        & $Python -B scripts/check_continuous.py target/continuous-control.json --control-only

        $runs += $control
        $runs += Invoke-FailoverRound $pair crash -Continuous
        [ordered]@{ schema = 1; runs = $runs } | ConvertTo-Json -Depth 8 -Compress |
            Set-Content -LiteralPath $candidate -Encoding utf8NoBOM
        & $Python -B scripts/check_continuous.py $candidate --pairs $pair
    }
    [IO.File]::Move($candidate, $result)
    Write-Host "Verified $Pairs pair(s) in target/continuous.json"
} finally {
    $env:LAB_DB_PASSWORD = $previous
    Pop-Location
}
