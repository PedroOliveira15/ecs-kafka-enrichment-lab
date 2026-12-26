#Requires -Version 7.4
param(
    [ValidateRange(1, 10)][int]$Pairs = 3,
    [switch]$SkipBuild,
    [string]$Python = ($IsWindows ? 'python' : 'python3')
)

Set-StrictMode -Version 3.0
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true

function Invoke-LabSql([string]$Sql) {
    docker @compose exec -T -e PGCONNECT_TIMEOUT=5 -e 'PGOPTIONS=-c statement_timeout=8000 -c lock_timeout=3000' `
        postgres psql -X -qAt -v ON_ERROR_STOP=1 -U telemetry -c $Sql
}

function Start-LabProcess([string]$Role, [string]$MainClass) {
    $name = "$project-$Role"
    $launch = @('run','-d','-T','--no-deps','--name',$name,'--entrypoint','java',
        '-v',"$($classes):/probe:ro",'-e',"FAILOVER_MODE=$Mode",'-e','SPRING_SQL_INIT_MODE=never')
    if ($Role -ne 'probe') { $launch += @('-e', "FAILOVER_WORKER_ID=$Role") }
    docker @compose @launch worker '-Dlogback.configurationFile=/probe/recovery-logback.xml' `
        '-Dloader.path=/probe' "-Dloader.main=$MainClass" -cp /app/network-worker.jar `
        org.springframework.boot.loader.launch.PropertiesLauncher | Out-Null

    # Resolve each disposable container once. Never take a Docker ID from a database record.
    $identity = docker inspect --type container --format $identityFormat $name
    if ($identity -cnotmatch "^([a-f0-9]{64}) /$name $project worker$") {
        throw "Unexpected container identity for $Role."
    }
    $containers[$Role] = $Matches[1]
}

function Stop-GatedWorker([string]$Role) {
    if ($Role -cnotin @('worker-a','worker-b')) { throw 'Invalid worker at the gate.' }
    $id = $containers[$Role]
    $actual = docker inspect --type container --format "$identityFormat {{.State.Running}}" $id
    if ($actual -cne "$id /$project-$Role $project worker true") { throw 'Refusing to stop an unverified worker.' }

    docker kill --signal KILL $id | Out-Null
    $state = docker inspect --type container `
        --format '{{.State.Status}} {{.State.OOMKilled}} {{.State.ExitCode}} {{.State.FinishedAt}}' $id
    if ($state -cnotmatch '^exited false (137) (\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z)$') {
        throw 'The gated process did not exit via the requested SIGKILL.'
    }
    $code = [int]$Matches[1]
    $exitTime = $Matches[2]
    # Docker and PostgreSQL share the local kernel clock. Preserve the observed process exit timestamp.
    $recorded = Invoke-LabSql @"
UPDATE failover_gate g SET killed_at = '$exitTime'::timestamptz
FROM event_outbox o
WHERE g.worker = '$Role' AND g.ready_at IS NOT NULL AND g.killed_at IS NULL
  AND o.event_id = g.event_id AND o.attempts = g.attempt AND o.published_at IS NULL
  AND o.available_at > '$exitTime'::timestamptz AND '$exitTime'::timestamptz <= clock_timestamp()
RETURNING g.worker;
"@
    if ($recorded -cne $Role) { throw 'Missed the active, unconfirmed first lease.' }
    Write-Host "SIGKILL | $Role | exit $code | first lease active"
    return $code
}

function Wait-LabProbe {
    $clock = [Diagnostics.Stopwatch]::StartNew()
    $code = $null
    do {
        if ($Mode -eq 'crash' -and $null -eq $code) {
            $owner = Invoke-LabSql @'
SELECT g.worker FROM failover_gate g JOIN event_outbox o ON o.event_id = g.event_id
WHERE g.ready_at IS NOT NULL AND g.killed_at IS NULL AND o.published_at IS NULL
  AND o.attempts = 1 AND o.available_at > clock_timestamp();
'@
            if ($owner) { $code = Stop-GatedWorker $owner }
            elseif ($clock.Elapsed.TotalSeconds -gt 140) { throw 'Timed out waiting for the ACK barrier.' }
        }
        $status = docker inspect --type container --format '{{.State.Status}} {{.State.ExitCode}}' $containers.probe
        if ($status -ceq 'exited 0') { break }
        if ($status -cne 'running 0') { throw "Probe stopped unexpectedly | $status" }
        if ($clock.Elapsed.TotalSeconds -gt 360) { throw 'Timed out waiting for the probe.' }
        Start-Sleep -Milliseconds 500
    } while ($true)

    $report = @(docker logs $containers.probe 2>&1 | Where-Object { $_ -clike 'FAILOVER_RESULT *' })
    if ($report.Count -ne 1) { throw 'Expected one completed observation.' }
    $row = $report[0].Substring('FAILOVER_RESULT '.Length) | ConvertFrom-Json -AsHashtable
    if ($row.mode -cne $Mode -or (($Mode -eq 'crash') -ne ($code -eq 137))) { throw 'Wrong run mode or exit.' }
    $requests = @(docker @compose logs --no-color directory | Select-String 'GET /devices/ONT-07')
    if ($requests.Count -lt 2 -or $requests[0].Line -notmatch ' 503 ' -or $requests[1].Line -notmatch ' 200 ') {
        throw 'Expected a separate HTTP 503 then 200 warm-up.'
    }
    $row['pair'] = $Pair
    $row['exitCode'] = $code
    Write-Host "PASS | $Mode | $($row.counter) effects | lag $($row.lag -join ',') | sentinel offsets $($row.sentinelOffsets -join ',')"
    return $row
}

function Invoke-FailoverRound([int]$Pair, [string]$Mode) {
    $project = 'enrichment-ha-' + [guid]::NewGuid().ToString('N')
    $compose = @('compose','--project-name',$project,'--file','compose.yaml')
    $containers = @{}
    Write-Host "Pair $Pair | $Mode | $project"
    $env:LAB_DB_PASSWORD = [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32))
    try {
        docker @compose up -d --wait --wait-timeout 150 kafka postgres directory | Out-Host
        foreach ($sql in 'src/main/resources/schema.sql','src/test/resources/inbox.sql','fixtures/failover.sql') {
            Invoke-LabSql (Get-Content -LiteralPath $sql -Raw) | Out-Host
        }
        foreach ($topic in 'network.readings.v1','network.enriched.v1','network.failed.v1') {
            $partitions = $topic -eq 'network.readings.v1' ? 4 : 1
            docker @compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 `
                --create --topic $topic --partitions $partitions --replication-factor 1 | Out-Host
        }
        docker @compose build --quiet worker | Out-Null
        Start-LabProcess worker-a dev.pedro.failover.FailoverWorker
        Start-LabProcess worker-b dev.pedro.failover.FailoverWorker
        Start-LabProcess probe dev.pedro.network.FailoverProbe
        Wait-LabProbe
    } catch {
        # Do not dump the environment, broker logs, SQL parameters or message bodies.
        foreach ($role in $containers.Keys) {
            $state = docker inspect --format '{{.State.Status}} {{.State.ExitCode}}' $containers[$role]
            Write-Host "$role | $state"
        }
        if ($containers.ContainsKey('probe')) {
            docker logs $containers.probe 2>&1 | Where-Object { $_ -clike 'FAILOVER_FAILURE *' } | Out-Host
            Invoke-LabSql 'SELECT count(*) AS rows, count(*) FILTER (WHERE published_at IS NULL) AS pending FROM event_outbox' |
                ForEach-Object { Write-Host "Outbox rows | pending | $_" }
        }
        throw
    } finally {
        try {
            foreach ($id in $containers.Values) { docker rm --force $id | Out-Null }
        } finally {
            docker @compose down --volumes --remove-orphans --rmi local --timeout 5 | Out-Host
        }
    }
}

$identityFormat = '{{.Id}} {{.Name}} {{index .Config.Labels "com.docker.compose.project"}} {{index .Config.Labels "com.docker.compose.service"}}'
if ($env:DOCKER_HOST -and $env:DOCKER_HOST -notmatch '^(npipe|unix):') { throw 'Use local Docker.' }
$context = docker context show
$endpoint = docker context inspect $context --format '{{.Endpoints.docker.Host}}'
if ($endpoint -notmatch '^(npipe|unix):') { throw 'Use local Docker.' }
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
