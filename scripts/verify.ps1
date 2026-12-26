#Requires -Version 7.4
param(
    [switch]$SkipBuild,
    [ValidateSet('Off','Check','Explore')][string]$Monitoring = 'Off',
    [string]$TriageJar,
    [ValidateSet('rules','qwen3')][string]$TriageEngine = 'rules'
)

Set-StrictMode -Version 3.0
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true

function Invoke-TestSql([string]$query) {
    docker @compose exec -T postgres psql -X -qAt -v ON_ERROR_STOP=1 -U telemetry -c $query
}

function Wait-ForMarkers([int]$count) {
    $timer = [Diagnostics.Stopwatch]::StartNew()
    do {
        $seen = [int](Invoke-TestSql 'SELECT count(*) FROM event_outbox WHERE published_at IS NOT NULL')
        if ($seen -eq $count) { return }
        if ($seen -gt $count) { throw 'Too many confirmed rows.' }
        Start-Sleep -Milliseconds 400
    } while ($timer.Elapsed.TotalSeconds -lt 35)
    throw "Expected $count markers and saw $seen."
}

function Test-Publisher {
    Invoke-TestSql (Get-Content -LiteralPath 'fixtures/backlog.sql' -Raw)
    Wait-ForMarkers 34
    $groups = Invoke-TestSql @'
SELECT count(*) FROM event_outbox
WHERE event_id LIKE 'backlog-%' AND published_at IS NOT NULL
GROUP BY published_at ORDER BY published_at;
'@
    if (($groups -join ',') -ne '16,16,1') { throw "Unexpected confirmation groups $groups" }
    $claims = Invoke-TestSql @'
SELECT event_id, attempts, published_at IS NULL FROM event_outbox
WHERE event_id IN ('backlog-01','backlog-34') ORDER BY event_id;
'@
    if (($claims -join ',') -cne 'backlog-01|2|f,backlog-34|1|t') { throw 'Invalid lease handling.' }
    Get-Content -LiteralPath 'scripts/check_metrics.py' -Raw | docker @compose exec -T directory python -B -
    # End the test reservation. A new attempt can now publish its pending record.
    Invoke-TestSql "UPDATE event_outbox SET available_at = now() WHERE event_id = 'backlog-34'"
    Wait-ForMarkers 35
    $records = docker @compose @broker /opt/kafka/bin/kafka-console-consumer.sh @bootstrap --from-beginning --topic network.enriched.v1 --timeout-ms 25000 --max-messages 35 --command-property group.protocol=classic
    $ids = @($records | Where-Object { $_ -notlike 'The consumer rebalance protocol (KIP-848)*' } |
        ForEach-Object { ($_ | ConvertFrom-Json).eventId } | Sort-Object)
    $expected = @(1..34 | ForEach-Object { 'backlog-{0:00}' -f $_ }) + @('evt-07')
    if (($ids -join ',') -cne ($expected -join ',')) { throw 'Missing or repeated enriched record.' }
    $last = docker @compose @broker /opt/kafka/bin/kafka-get-offsets.sh @bootstrap --topic network.enriched.v1
    if ($last -cne 'network.enriched.v1:0:35') { throw "Unexpected final offset $last" }
    Write-Host 'PASS | Backlog | 16 + 16 + 1 rows | expired lease reclaimed | active lease respected | 35 unique outputs'
}

function Test-WorkerPackage {
    # Never ship the SQL triggers or the test consumer in the runnable image.
    $jar = [IO.Compression.ZipFile]::OpenRead((Resolve-Path -LiteralPath 'target/network-worker.jar').Path)
    try {
        $forbidden = @('inbox.sql', 'recovery.sql', 'recovery-logback.xml')
        foreach ($entry in $jar.Entries) {
            if ($entry.Name -in $forbidden -or $entry.Name -match '^(ReadingInbox|RecoveryProbe|RecoveryFixture).*\.class$') {
                throw 'Test-only recovery code was packaged with the worker.'
            }
        }
    } finally {
        $jar.Dispose()
    }
}

function Test-PostAckRecovery {
    $classes = (Resolve-Path -LiteralPath 'target/test-classes').Path
    # Run test-only Kotlin against the packaged worker's dependencies on the same private network.
    $trace = @(docker @compose run --rm --no-deps -T --entrypoint java -e LAB_RECOVERY=1 `
        --volume "${classes}:/probe:ro" worker `
        '-Dlogback.configurationFile=/probe/recovery-logback.xml' '-Dloader.path=/probe' `
        '-Dloader.main=dev.pedro.network.RecoveryProbe' -cp /app/network-worker.jar `
        org.springframework.boot.loader.launch.PropertiesLauncher | ForEach-Object {
            if ($_.StartsWith("RECOVERY`t", [StringComparison]::Ordinal)) {
                Write-Host $_
                $_.Substring(9)
            } else { Write-Host $_ }
        })
    if ($trace.Count -ne 7) { throw 'Incomplete recovery trace.' }
    $trace | Set-Content -LiteralPath 'target/recovery.tsv' -Encoding utf8NoBOM
    $reference = Get-Content -LiteralPath 'docs/recovery.tsv' -Encoding utf8
    if (-not [string]::Equals(($trace -join "`n"), ($reference -join "`n"), [StringComparison]::Ordinal)) {
        throw 'Recovery trace mismatch. Compare target/recovery.tsv with docs/recovery.tsv.'
    }
    Write-Host 'PASS | Recovery | 2 Kafka offsets | 1 receipt | 1 counter increment | 0 pending'
}

function Show-Lab {
    $endpoint = docker @compose port grafana 3000
    if ($endpoint -notmatch '^127\.0\.0\.1:[0-9]+$') { throw 'Unexpected dashboard binding.' }
    $health = Invoke-RestMethod -Uri "http://$endpoint/api/health" -NoProxy -MaximumRedirection 0 -TimeoutSec 8
    if ($health.database -ne 'ok') { throw 'Dashboard unavailable on loopback.' }
    Write-Host "Grafana at http://$endpoint/d/ecs-outbox"
    Write-Host "Temporary login for this run only | lab | $env:LAB_GRAFANA_PASSWORD"
    $total = 35
    $prompt = if ($TriageJar) { 'b = 60 more readings, m = assess latest metrics, Enter = stop' }
              else { 'Enter b for 60 more readings or Enter to stop and remove the lab' }
    do {
        $choice = Read-Host $prompt
        if ($TriageJar -and $choice -eq 'm') {
            $current = Get-Content -LiteralPath scripts/prometheus_windows.py -Raw |
                docker @compose exec -T directory python -B -
            Invoke-MetricObservation $current
        }
        if ($choice -eq 'b') {
            $prefix = [guid]::NewGuid().ToString('N')
            1..60 | ForEach-Object { $event.Replace('evt-07', "$prefix-$_") } |
                docker @compose @broker /opt/kafka/bin/kafka-console-producer.sh @bootstrap --topic network.readings.v1 --command-property acks=all
            $total += 60
            Wait-ForMarkers $total
            Write-Host "PASS | Interactive burst | $total confirmed events since startup"
        }
    } while ($choice -eq 'b' -or ($TriageJar -and $choice -eq 'm'))
}

if ($env:DOCKER_HOST -and $env:DOCKER_HOST -notmatch '^(npipe|unix):') { throw 'Use local Docker.' }
$context = docker context show
$endpoint = docker context inspect $context --format '{{.Endpoints.docker.Host}}'
if ($endpoint -notmatch '^(npipe|unix):') { throw 'Use local Docker.' }

if ($TriageJar) {
    if ($Monitoring -eq 'Off') { throw 'Use -Monitoring Check or Explore with -TriageJar.' }
    $TriageJar = (Resolve-Path -LiteralPath $TriageJar).Path
    if (!(Test-Path -LiteralPath $TriageJar -PathType Leaf) -or $TriageJar -notlike '*.jar') {
        throw 'Supply the local triage-lab.jar that you built.'
    }
}
$TriageEngine = $TriageEngine.ToLowerInvariant()

Push-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)
$project = 'enrichment-lab-' + [guid]::NewGuid().ToString('N')
$compose = @('compose', '--project-name', $project, '--file', 'compose.yaml')
$previous = $env:LAB_DB_PASSWORD
$env:LAB_DB_PASSWORD = [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32))
$previousGrafana = $env:LAB_GRAFANA_PASSWORD
$env:LAB_GRAFANA_PASSWORD = $null
if ($Monitoring -ne 'Off') {
    $compose += @('--file', 'compose.monitoring.yaml')
    $env:LAB_GRAFANA_PASSWORD = [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(24))
}
if ($Monitoring -eq 'Explore') { $compose += @('--file', 'compose.explore.yaml') }
$started = $false
try {
    docker @compose config --quiet
    if (-not $SkipBuild) {
        mvn -B -ntp -C "-DfailIfNoTests=true" clean verify
    }
    if (-not (Test-Path -LiteralPath 'target/network-worker.jar' -PathType Leaf)) { throw 'Package the service first.' }
    Test-WorkerPackage
    $started = $true
    docker @compose up -d --wait --wait-timeout 150 kafka postgres directory
    if ($Monitoring -ne 'Off') { docker @compose up -d --no-deps prometheus grafana }
    $broker = @('exec', '-T', 'kafka')
    $bootstrap = @('--bootstrap-server', 'kafka:9092')
    foreach ($topic in @('network.readings.v1', 'network.enriched.v1', 'network.failed.v1')) {
        docker @compose @broker /opt/kafka/bin/kafka-topics.sh @bootstrap --create --topic $topic --partitions 1 --replication-factor 1
    }
    docker @compose up -d --build --no-deps worker
    $startup = [Diagnostics.Stopwatch]::StartNew()
    while ((Invoke-TestSql "SELECT to_regclass('public.event_outbox') IS NOT NULL") -cne 't') {
        $running = @(docker @compose ps --status running --services worker)
        if ($running -notcontains 'worker' -or $startup.Elapsed.TotalSeconds -gt 75) {
            throw 'Worker did not initialize its schema. Check the container logs.'
        }
        Start-Sleep -Milliseconds 750
    }
    $event = '{"eventId":"evt-07","deviceId":"ont-07","latencyMs":325}'
    $conflict = $event.Replace('325', '110')
    @($event, $event, $conflict) | docker @compose @broker /opt/kafka/bin/kafka-console-producer.sh @bootstrap --topic network.readings.v1

    $reader = @('/opt/kafka/bin/kafka-console-consumer.sh') + $bootstrap +
        @('--from-beginning', '--timeout-ms', '45000', '--max-messages', '1', '--command-property','group.protocol=classic','--topic')
    $published = docker @compose @broker @reader network.enriched.v1
    $actual = $published | Where-Object { $_ -notlike 'The consumer rebalance protocol (KIP-848)*' } | ConvertFrom-Json
    if (!$actual -or $actual.eventId -cne 'evt-07' -or $actual.deviceId -cne 'ONT-07' -or
        $actual.team -cne 'NOC-SOUTH' -or $actual.region -cne 'MG' -or
        $actual.status -cne 'DEGRADED' -or $actual.latencyMs -ne 325) {
        throw 'Wrong enriched event.'
    }
    $failed = docker @compose @broker @reader network.failed.v1
    $failed = $failed | Where-Object { $_ -notlike 'The consumer rebalance protocol (KIP-848)*' }
    if ($failed -cne 'network.readings.v1:0:2') { throw 'Missing or incorrect replay pointer.' }
    $offsets = docker @compose @broker /opt/kafka/bin/kafka-get-offsets.sh @bootstrap --topic 'network.*'
    foreach ($offset in @('network.readings.v1:0:3','network.enriched.v1:0:1','network.failed.v1:0:1')) {
        if ($offsets -cnotcontains $offset) { throw "Expected $offset. Observed $offsets" }
    }
    Wait-ForMarkers 1
    $sql = @'
SELECT r.event_id, r.device_id, r.latency_ms, r.team, o.published_at IS NOT NULL
FROM network_reading r FULL JOIN event_outbox o ON o.event_id = r.event_id;
'@
    $rows = docker @compose exec -T postgres psql -X -U telemetry -At -v ON_ERROR_STOP=1 -c $sql
    if (@($rows).Count -ne 1 -or $rows -cne 'evt-07|ONT-07|325|NOC-SOUTH|t') {
        throw "Unexpected database result: $rows"
    }
    $requests = @(docker @compose logs --no-color directory | Select-String 'GET /devices/ONT-07')
    if ($requests.Count -ne 2 -or $requests[0].Line -notmatch ' 503 ' -or $requests[1].Line -notmatch ' 200 ') {
        throw 'Expected one failed HTTP request and one successful retry.'
    }
    Write-Host 'PASS | API 503 then 200 | 3 Kafka inputs | 1 enriched event | 1 conflict pointer'
    Write-Host 'PASS | PostgreSQL | 1 reading, 1 published outbox row'
    Test-Publisher
    if ($Monitoring -ne 'Off') {
        Get-Content -LiteralPath 'scripts/check_metrics.py' -Raw |
            docker @compose exec -T -e CHECK_DASHBOARD=1 -e LAB_GRAFANA_PASSWORD directory python -B -
    }
    if ($Monitoring -ne 'Off') { . ./scripts/triage-export.ps1 }
    if ($Monitoring -eq 'Check') {
        Test-TriageExport
    } elseif ($Monitoring -eq 'Explore') { Show-Lab }
    else { Test-PostAckRecovery }
} catch {
    if ($started) {
        docker @compose logs --no-color --tail 65 worker directory
    }
    throw
} finally {
    try {
        if ($started) { docker @compose down --volumes --rmi local --timeout 10 }
    } finally {
        $env:LAB_DB_PASSWORD = $previous
        $env:LAB_GRAFANA_PASSWORD = $previousGrafana
        Pop-Location
    }
}
