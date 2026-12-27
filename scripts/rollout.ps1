#Requires -Version 7.4
param(
    [switch]$SkipBuild,
    [string]$Python = ($IsWindows ? 'python' : 'python3')
)

Set-StrictMode -Version 3.0
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
. "$PSScriptRoot/failover-shared.ps1"
. "$PSScriptRoot/worker-package.ps1"

# Compile A from the immutable pre-migration sources. Never take a user-supplied JAR or Git ref.
$baseline = '84a377a8135ea6ec07c3b56ee39000baf279f660'
function New-StrictReader {
    if ((git rev-parse --verify "$baseline^{commit}") -cne $baseline) {
        throw 'A full Git clone containing the pinned pre-migration commit is required.'
    }
    $folder = Join-Path (Get-Location).Path ('target/reader-' + [guid]::NewGuid().ToString('N'))
    New-Item -ItemType Directory -Path $folder | Out-Null
    git -c core.autocrlf=false archive --format=zip "--output=$folder/source.zip" $baseline -- pom.xml src/main
    Expand-Archive -LiteralPath "$folder/source.zip" -DestinationPath $folder
    mvn -B -ntp -C -f "$folder/pom.xml" -DskipTests package | Out-Host
    return $folder
}

function Invoke-RolloutTrial([ValidateSet('control','restart','canary')][string]$Mode) {
    $project = 'enrichment-roll-' + [guid]::NewGuid().ToString('N')
    $compose = @('--host',$endpoint,'compose','--project-name',$project,'--file','compose.yaml')
    Write-Host "Starting $Mode | $project"
    $env:LAB_DB_PASSWORD = [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32))
    try {
        docker @compose up -d --wait --wait-timeout 150 kafka postgres directory | Out-Host
        # A populated v1 database is essential. The current fresh-install schema would hide a failed ALTER.
        foreach ($sql in "$strict/src/main/resources/schema.sql",'src/test/resources/inbox.sql') {
            Invoke-LabSql (Get-Content -LiteralPath $sql -Raw) | Out-Host
        }
        foreach ($topic in 'network.readings.v1','network.enriched.v1','network.failed.v1') {
            $partitions = $topic -eq 'network.readings.v1' ? 4 : 1
            docker @compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 `
                --create --topic $topic --partitions $partitions --replication-factor 1 | Out-Host
        }
        docker @compose build --quiet worker | Out-Null
        $launch = @('run','--rm','-T','--no-deps','--entrypoint','java',
            '-v',"$($probeJar):/probe.jar:ro",'-v',"$($probeLog):/probe-logback.xml:ro",'-v',"$($original):/baseline.jar:ro",
            '-e',"ROLLOUT_MODE=$Mode",'-e','SPRING_SQL_INIT_MODE=never')
        # The probe owns both worker processes, sharing only a private network and tmpfs.
        # Filter all application diagnostics before forwarding them to CI.
        $lines = @(docker @compose @launch worker '-Xmx256m' '-Dlogback.configurationFile=/probe-logback.xml' `
            '-Dloader.path=/probe.jar' '-Dloader.main=dev.pedro.rollout.RolloutProbe' -cp /app/network-worker.jar `
            org.springframework.boot.loader.launch.PropertiesLauncher | ForEach-Object {
                if ($_ -cmatch '^ROLLOUT_TIMING (ready|watch|trigger|removed|takeover|restored)=[0-9]{1,12}$') {
                    Write-Host $_
                } elseif ($_ -cmatch '^ROLLOUT_PRECHECK ageUs=[0-9]{1,12} pending=[0-9]{1,5} leased=[0-9]{1,5}$') {
                    Write-Host $_
                } elseif ($_.StartsWith('ROLLOUT_FAILURE ')) { Write-Host $_ }
                elseif ($_.StartsWith('ROLLOUT_RESULT ')) { $_ }
            })
        if ($lines.Count -ne 1) { throw 'Missing or duplicate rollout record.' }
        $trial = ConvertFrom-Json -InputObject $lines[0].Substring('ROLLOUT_RESULT '.Length) -AsHashtable
        if ($trial.mode -cne $Mode) { throw 'Unexpected rollout mode.' }
        return $trial
    } finally {
        docker @compose down --volumes --remove-orphans --rmi local --timeout 5 | Out-Host
    }
}

$previous = $env:LAB_DB_PASSWORD
Push-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)
try {
    $endpoint = Get-LocalDockerEndpoint
    & $Python -B -c 'import sys; sys.exit(0 if sys.version_info >= (3, 10) else 1)'
    $result = Join-Path (Get-Location).Path 'target/rollout.json'
    $candidate = Join-Path (Get-Location).Path 'target/rollout.candidate.json'
    # A failed repeat must not leave a stale summary next to the current candidate.
    foreach ($name in 'rollout','rollout-summary') {
        $old = Join-Path (Get-Location).Path "target/$name.json"
        $previousFile = Join-Path (Get-Location).Path "target/$name.previous.json"
        if ([IO.File]::Exists($old)) { [IO.File]::Move($old, $previousFile, $true) }
    }
    if (-not $SkipBuild) { mvn -B -ntp -C "-DfailIfNoTests=true" clean verify }
    Test-WorkerPackage
    $classes = (Resolve-Path -LiteralPath 'target/test-classes').Path
    $strict = New-StrictReader
    $original = (Resolve-Path -LiteralPath "$strict/target/network-worker.jar").Path
    # Avoid repeated class lookups against a host-mounted directory on Docker Desktop.
    # The fixtures stay in a second, read-only JAR. Only network-worker.jar enters the image.
    $probeJar = Join-Path $strict 'probe.jar'
    $probeLog = Join-Path $classes 'recovery-logback.xml'
    jar --create --file $probeJar --no-manifest -C $classes .
    $loader = @("-Dloader.path=$probeJar", '-Dloader.main=dev.pedro.rollout.ContractProbe', '-cp')
    java @loader $original org.springframework.boot.loader.launch.PropertiesLauncher A
    java @loader target/network-worker.jar org.springframework.boot.loader.launch.PropertiesLauncher B
    $runs = @()
    foreach ($mode in 'control','restart','canary') {
        $runs += Invoke-RolloutTrial $mode
        [ordered]@{ schema = 1; baseline = $baseline; runs = $runs } | ConvertTo-Json -Depth 12 -Compress |
            Set-Content -LiteralPath $candidate -Encoding utf8NoBOM
        if ($mode -ne 'canary') {
            & $Python -B scripts/check_rollout.py $candidate --partial
        } else {
            & $Python -B scripts/check_rollout.py $candidate --summary target/rollout-summary.json
        }
    }
    [IO.File]::Move($candidate, $result)
    Write-Host 'Verified the release and compatible rollback in target/rollout.json'
} finally {
    $env:LAB_DB_PASSWORD = $previous
    Pop-Location
}
