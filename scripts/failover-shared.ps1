# Shared only by the disposable, local failover scenarios. No application code uses this gate.
$identityFormat = '{{.Id}} {{.Name}} {{index .Config.Labels "com.docker.compose.project"}} {{index .Config.Labels "com.docker.compose.service"}}'

function Get-LocalDockerEndpoint {
    # Pin every command, including cleanup, to the local socket selected at startup.
    $local = '\A(?:unix:///(?!/)[^\r\n]+|npipe:////\./pipe/[\w.-]+)\z'
    if ($env:DOCKER_HOST -and $env:DOCKER_HOST -cnotmatch $local) { throw 'Use local Docker.' }
    $context = docker context show
    $endpoint = docker context inspect $context --format '{{.Endpoints.docker.Host}}'
    if (-not ($endpoint -is [string]) -or $endpoint -cnotmatch $local) { throw 'Use local Docker.' }
    return $endpoint
}

function Invoke-LabSql([string]$Sql) {
    docker @compose exec -T -e PGCONNECT_TIMEOUT=5 -e 'PGOPTIONS=-c statement_timeout=8000 -c lock_timeout=3000' `
        postgres psql -X -qAt -v ON_ERROR_STOP=1 -U telemetry -c $Sql
}

function Start-LabProcess([string]$Role, [string]$MainClass) {
    $name = "$project-$Role"
    $launch = @('run','-d','-T','--no-deps','--name',$name,'--entrypoint','java',
        '-v',"$($classes):/probe:ro",'-e',"FAILOVER_MODE=$Mode",'-e','SPRING_SQL_INIT_MODE=never')
    if ($Role -ne 'probe') {
        $launch += @('-e', "FAILOVER_WORKER_ID=$Role")
        if ($Monitor) {
            $launch += @('-e', "FAILOVER_LEAD=$Lead")
            if ($ShortPause) { $launch += @('-e','FAILOVER_SHORT_PAUSE=true') }
        }
    }
    docker @compose @launch worker '-Dlogback.configurationFile=/probe/recovery-logback.xml' `
        '-Dloader.path=/probe' "-Dloader.main=$MainClass" -cp /app/network-worker.jar `
        org.springframework.boot.loader.launch.PropertiesLauncher | Out-Null

    # Resolve each disposable container once. Never take a Docker ID from a database record.
    $identity = docker --host $endpoint inspect --type container --format $identityFormat $name
    if ($identity -cnotmatch "^([a-f0-9]{64}) /$name $project worker$") {
        throw "Unexpected container identity for $Role."
    }
    $containers[$Role] = $Matches[1]
}

function Stop-GatedWorker([string]$Role) {
    if ($Mode -cne 'crash' -or $Role -cnotin @('worker-a','worker-b')) { throw 'Invalid worker at the gate.' }
    $id = $containers[$Role]
    if ($id -cnotmatch '^[a-f0-9]{64}$') { throw 'Missing worker identity.' }
    $actual = docker --host $endpoint inspect --type container --format "$identityFormat {{.State.Running}}" $id
    if ($actual -cne "$id /$project-$Role $project worker true") { throw 'Refusing to stop an unverified worker.' }

    if ($Continuous) {
        # Record authorization on the database clock only after verifying the disposable publisher.
        $requested = Invoke-LabSql @"
UPDATE failover_gate g SET requested_at = clock_timestamp()
FROM event_outbox o
WHERE g.worker = '$Role' AND g.ready_at IS NOT NULL AND g.requested_at IS NULL AND g.killed_at IS NULL
  AND g.event_id = 'fail-0001' AND g.attempt = 1 AND o.event_id = g.event_id
  AND o.attempts = g.attempt AND o.published_at IS NULL AND o.available_at > clock_timestamp()
RETURNING g.worker;
"@
        if ($requested -cne $Role) { throw 'No active, unconfirmed first lease at stop request.' }
    }
    docker --host $endpoint kill --signal KILL $id | Out-Null
    $state = docker --host $endpoint inspect --type container `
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

function Read-ProbeResult {
    # The observer prints one compact JSON document last. Join any split Docker log frames
    # from that marker onward, ignoring earlier warnings and keeping stderr separate.
    $marker = "${scenario}_RESULT "
    $lines = @(docker --host $endpoint logs $containers.probe 2>$null)
    $starts = @(for ($i = 0; $i -lt $lines.Count; $i++) {
        if ($lines[$i].StartsWith($marker, [StringComparison]::Ordinal)) { $i }
    })
    if ($starts.Count -ne 1) { throw 'Expected one completed observation.' }
    $json = ($lines[$starts[0]..($lines.Count - 1)] -join '').Substring($marker.Length)
    try { return ConvertFrom-Json -InputObject $json -AsHashtable }
    catch { throw 'Incomplete or malformed probe result.' }
}

function Wait-LabProbe {
    $gateTimeout = $Continuous ? 180 : 140
    $probeTimeout = $Continuous ? 480 : 360
    $clock = [Diagnostics.Stopwatch]::StartNew()
    $code = $null
    do {
        if ($Mode -eq 'crash' -and $null -eq $code) {
            $owner = Invoke-LabSql @'
SELECT g.worker FROM failover_gate g JOIN event_outbox o ON o.event_id = g.event_id
WHERE g.ready_at IS NOT NULL AND g.killed_at IS NULL AND o.published_at IS NULL
  AND o.attempts = 1 AND o.available_at > clock_timestamp();
'@
            if ($owner) {
                if ($Monitor -and $owner -cne $Lead) { throw 'The expected test publisher did not reach the gate.' }
                $code = Stop-GatedWorker $owner
                if ($Monitor -and $TriageJar) { Invoke-PartitionTriage }
            }
            elseif ($clock.Elapsed.TotalSeconds -gt $gateTimeout) { throw 'Timed out waiting for the ACK barrier.' }
        }
        $status = docker --host $endpoint inspect --type container --format '{{.State.Status}} {{.State.ExitCode}}' $containers.probe
        if ($status -ceq 'exited 0') { break }
        if ($status -cne 'running 0') { throw "Probe stopped unexpectedly | $status" }
        if ($clock.Elapsed.TotalSeconds -gt $probeTimeout) { throw 'Timed out waiting for the probe.' }
        Start-Sleep -Milliseconds 500
    } while ($true)

    $row = Read-ProbeResult
    if ($row.mode -cne $Mode -or (($Mode -eq 'crash') -ne ($code -eq 137))) { throw 'Wrong run mode or exit.' }
    if ($Mode -eq 'crash' -and $row.barrier.worker -cne $owner) { throw 'Gate and observed publisher differ.' }
    $requests = @(docker @compose logs --no-color directory | Select-String 'GET /devices/ONT-07')
    if ($requests.Count -lt 2 -or $requests[0].Line -notmatch ' 503 ' -or $requests[1].Line -notmatch ' 200 ') {
        throw 'Expected a separate HTTP 503 then 200 warm-up.'
    }
    if ($Continuous -and ($requests[0].Line -cnotmatch '"GET /devices/ONT-07 HTTP/[\d.]+" 503 ' -or
        $requests[1..($requests.Count - 1)].Line -cnotmatch '"GET /devices/ONT-07 HTTP/[\d.]+" 200 ')) {
        throw 'Unexpected directory response after warm-up.'
    }
    $row['pair'] = $Pair
    $row['exitCode'] = $code
    $statusLabel = $Continuous ? 'PROBE' : 'PASS'
    Write-Host "$statusLabel | $Mode | $($row.counter) effects | lag $($row.lag -join ',') | sentinel offsets $($row.sentinelOffsets -join ',')"
    return $row
}

function Invoke-FailoverRound(
    [int]$Pair, [ValidateSet('control','crash')][string]$Mode, [switch]$Continuous,
    [switch]$Monitor, [ValidateSet('worker-a','worker-b')][string]$Lead = 'worker-a', [switch]$ShortPause
) {
    if (($Monitor -and !$Continuous) -or ($ShortPause -and (!$Monitor -or $Mode -cne 'control'))) {
        throw 'Invalid partition exercise.'
    }
    $scenario = $Continuous ? 'CONTINUOUS' : 'FAILOVER'
    $probe = $Continuous ? 'dev.pedro.network.FailoverTrafficProbe' : 'dev.pedro.network.FailoverProbe'
    $project = 'enrichment-ha-' + [guid]::NewGuid().ToString('N')
    $compose = @('--host',$endpoint,'compose','--project-name',$project,'--file','compose.yaml')
    if ($Monitor) {
        $compose += @('--file','compose.monitoring.yaml','--file','compose.partitions.yaml')
    }
    $containers = @{}
    Write-Host "Pair $Pair | $Mode | $project"
    $env:LAB_DB_PASSWORD = [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32))
    try {
        docker @compose up -d --wait --wait-timeout 150 kafka postgres directory | Out-Host
        foreach ($sql in 'src/main/resources/schema.sql','src/test/resources/inbox.sql','fixtures/failover.sql') {
            Invoke-LabSql (Get-Content -LiteralPath $sql -Raw) | Out-Host
        }
        if ($Continuous) { Invoke-LabSql (Get-Content -LiteralPath 'fixtures/continuous.sql' -Raw) | Out-Host }
        foreach ($topic in 'network.readings.v1','network.enriched.v1','network.failed.v1') {
            $partitions = $topic -eq 'network.readings.v1' ? 4 : 1
            docker @compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 `
                --create --topic $topic --partitions $partitions --replication-factor 1 | Out-Host
        }
        docker @compose build --quiet worker | Out-Null
        if ($Monitor) {
            docker @compose up --build -d --wait --wait-timeout 90 partition-observer prometheus grafana | Out-Host
        }
        Start-LabProcess worker-a dev.pedro.failover.FailoverWorker
        Start-LabProcess worker-b dev.pedro.failover.FailoverWorker
        Start-LabProcess probe $probe
        $result = Wait-LabProbe
        if ($Monitor) { Save-PartitionObservation $result }
        return $result
    } catch {
        # Do not dump the environment, broker logs, SQL parameters or message bodies.
        foreach ($role in $containers.Keys) {
            $state = docker --host $endpoint inspect --format '{{.State.Status}} {{.State.ExitCode}}' $containers[$role]
            Write-Host "$role | $state"
        }
        if ($containers.ContainsKey('probe')) {
            docker --host $endpoint logs $containers.probe 2>&1 | Where-Object { $_ -clike "${scenario}_FAILURE *" } | Out-Host
            Invoke-LabSql 'SELECT count(*) AS rows, count(*) FILTER (WHERE published_at IS NULL) AS pending FROM event_outbox' |
                ForEach-Object { Write-Host "Outbox rows | pending | $_" }
        }
        throw
    } finally {
        try {
            foreach ($id in $containers.Values) { docker --host $endpoint rm --force $id | Out-Null }
        } finally {
            docker @compose down --volumes --remove-orphans --rmi local --timeout 5 | Out-Host
        }
    }
}
