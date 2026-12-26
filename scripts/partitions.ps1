#Requires -Version 7.4
param(
    [ValidateSet('worker-a','worker-b','both')][string]$Worker = 'both',
    [switch]$SkipPause,
    [switch]$SkipBuild,
    [string]$TriageJar,
    [ValidateSet('rules','qwen3')][string]$TriageEngine = 'rules',
    [string]$Python = ($IsWindows ? 'python' : 'python3')
)

Set-StrictMode -Version 3.0
$Worker = $Worker.ToLowerInvariant()
$TriageEngine = $TriageEngine.ToLowerInvariant()
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
. "$PSScriptRoot/failover-shared.ps1"
. "$PSScriptRoot/worker-package.ps1"
. "$PSScriptRoot/partition-monitor.ps1"
if ($TriageJar) {
    $TriageJar = (Resolve-Path -LiteralPath $TriageJar).ProviderPath
    if (![IO.File]::Exists($TriageJar) -or [IO.Path]::GetExtension($TriageJar) -ne '.jar') { throw 'Expected a local triage JAR.' }
} elseif ($TriageEngine -ne 'rules') { throw 'Supply a local triage JAR for Qwen3.' }
$previous = $env:LAB_DB_PASSWORD, $env:LAB_GRAFANA_PASSWORD
Push-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)
try {
    $endpoint = Get-LocalDockerEndpoint
    & $Python -B -c 'import sys; sys.exit(0 if sys.version_info >= (3, 10) else 1)'
    if (!$SkipBuild) { mvn -B -ntp -C "-DfailIfNoTests=true" verify }
    Test-WorkerPackage
    Test-PartitionRules
    $classes = (Resolve-Path -LiteralPath 'target/test-classes').Path
    $outDir = Join-Path (Get-Location).Path ('target/partitions-' + [guid]::NewGuid().ToString('N'))
    [void][IO.Directory]::CreateDirectory($outDir)
    Write-Host "New local capture | $outDir"
    $env:LAB_GRAFANA_PASSWORD = [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32))

    $leads = if ($Worker -ceq 'both') { 'worker-a','worker-b' } else { $Worker }
    $pairId = 0
    $runs = @()
    foreach ($publisher in $leads) {
        $pairId++
        $control = Invoke-FailoverRound $pairId control -Continuous -Monitor -Lead $publisher
        $pilot = Join-Path $outDir 'control.json'
        [ordered]@{ schema = 1; runs = @($control) } | ConvertTo-Json -Depth 10 -Compress |
            Set-Content -LiteralPath $pilot -Encoding utf8NoBOM
        & $Python -B scripts/check_continuous.py $pilot --control-only
        & $Python -B scripts/check_partitions.py $pilot --pilot
        $runs += $control
        $runs += Invoke-FailoverRound $pairId crash -Continuous -Monitor -Lead $publisher
        $partial = Join-Path $outDir 'candidate.json'
        [ordered]@{ schema = 1; runs = $runs } | ConvertTo-Json -Depth 10 -Compress |
            Set-Content -LiteralPath $partial -Encoding utf8NoBOM
        & $Python -B scripts/check_continuous.py $partial --pairs $pairId
    }
    $pause = $null
    if (!$SkipPause) { $pause = Invoke-FailoverRound 1 control -Continuous -Monitor -Lead worker-a -ShortPause }
    [ordered]@{ schema = 1; runs = $runs; pause = $pause } | ConvertTo-Json -Depth 10 -Compress |
        Set-Content -LiteralPath $partial -Encoding utf8NoBOM
    $flags = @()
    if ($SkipPause) { $flags += '--skip-pause' }
    if ($TriageJar) { $flags += @('--live',$TriageEngine) }
    & $Python -B scripts/check_partitions.py $partial --worker $Worker --write @flags
    [IO.File]::Move($partial,(Join-Path $outDir 'results.json'))
    Write-Host "Verified partition evidence | $outDir"
} finally {
    $env:LAB_DB_PASSWORD, $env:LAB_GRAFANA_PASSWORD = $previous
    Pop-Location
}
