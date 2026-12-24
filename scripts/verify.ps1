#Requires -Version 7.4
param([switch]$SkipBuild)

Set-StrictMode -Version 3.0
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true

Push-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)
$project = 'enrichment-lab-' + [guid]::NewGuid().ToString('N')
$compose = @('compose', '--project-name', $project, '--file', 'compose.yaml')
$previous = $env:LAB_DB_PASSWORD
$env:LAB_DB_PASSWORD = [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32))
$started = $false
try {
    docker @compose config --quiet
    if (-not $SkipBuild) {
        mvn -B -ntp -C "-DfailIfNoTests=true" clean verify
    }
    if (-not (Test-Path -LiteralPath 'target/network-worker.jar' -PathType Leaf)) { throw 'Package the service first.' }
    $started = $true
    docker @compose up -d --wait --wait-timeout 150 kafka postgres directory
    $broker = @('exec', '-T', 'kafka')
    $bootstrap = @('--bootstrap-server', 'kafka:9092')
    foreach ($topic in @('network.readings.v1', 'network.enriched.v1', 'network.failed.v1')) {
        docker @compose @broker /opt/kafka/bin/kafka-topics.sh @bootstrap --create --topic $topic --partitions 1 --replication-factor 1
    }
    docker @compose up -d --build --no-deps worker
    $event = '{"eventId":"evt-07","deviceId":"ont-07","latencyMs":325}'
    $conflict = $event.Replace('325', '110')
    @($event, $event, $conflict) | docker @compose @broker /opt/kafka/bin/kafka-console-producer.sh @bootstrap --topic network.readings.v1

    $reader = @('/opt/kafka/bin/kafka-console-consumer.sh') + $bootstrap +
        @('--from-beginning', '--timeout-ms', '45000', '--max-messages', '1', '--topic')
    $published = docker @compose @broker @reader network.enriched.v1
    $actual = $published | ConvertFrom-Json
    if ($actual.eventId -cne 'evt-07' -or $actual.deviceId -cne 'ONT-07' -or
        $actual.team -cne 'NOC-SOUTH' -or $actual.region -cne 'MG' -or
        $actual.status -cne 'DEGRADED' -or $actual.latencyMs -ne 325) {
        throw 'Wrong enriched event.'
    }
    $failed = docker @compose @broker @reader network.failed.v1
    if ($failed -cne 'network.readings.v1:0:2') { throw 'Missing or incorrect replay pointer.' }
    $offsets = docker @compose @broker /opt/kafka/bin/kafka-get-offsets.sh @bootstrap --topic 'network.*'
    foreach ($offset in @('network.readings.v1:0:3','network.enriched.v1:0:1','network.failed.v1:0:1')) {
        if ($offsets -cnotcontains $offset) { throw "Expected $offset. Observed $offsets" }
    }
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
        Pop-Location
    }
}
