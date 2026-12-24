#Requires -Version 7.4
# Compare isolated, committed snapshots. Run once per variant, sequentially.
param(
    [ValidateSet('Original','Fixed50','Adaptive')][string]$Variant = 'Adaptive',
    [string]$OutputDir,
    [switch]$Offline
)
Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
$local = Split-Path -Parent $PSScriptRoot
$ref = '59f1c307c2336e0268ed1063558d984514ac8dc8'
if ($Variant -eq 'Adaptive') { $ref = git -C $local rev-parse --verify HEAD }
if (!$OutputDir) {
    $OutputDir = Join-Path $local ('build/' + $Variant + '-' + [guid]::NewGuid().ToString('N'))
}
$sha = git -C $local rev-parse --verify "$ref^{commit}"
if ($sha -cne $ref) { throw 'Missing benchmark revision in the local clone.' }
if ($env:DOCKER_HOST -and $env:DOCKER_HOST -notmatch '^(npipe|unix):') { throw 'Use a local Docker engine.' }
$context = docker context show
$endpoint = docker context inspect $context --format '{{.Endpoints.docker.Host}}'
if ($endpoint -notmatch '^(npipe|unix):') { throw 'Use a local Docker engine.' }
if (Test-Path -LiteralPath $OutputDir) { throw 'Choose a new output directory.' }
$out = [IO.Directory]::CreateDirectory([IO.Path]::GetFullPath($OutputDir)).FullName
$project = 'enrichment-bench-' + [guid]::NewGuid().ToString('N')
$work = Join-Path ([IO.Path]::GetTempPath()) $project
if (Test-Path -LiteralPath $work) { throw 'Unexpected temporary directory.' }
$root = [IO.Directory]::CreateDirectory($work).FullName
$archive = Join-Path $root 'worker.zip'
$src = Join-Path $root 'worker'
$compose = @('compose','--project-name',$project,'--file','compose.yaml')
$broker = @('exec','-T','kafka')
$boot = @('--bootstrap-server','kafka:9092')
$started = $false
$entered = $false
$old = $env:LAB_DB_PASSWORD
$n = 60
$repeats = 3
$duplicates = 6
$inputTopic = 'network.readings.v1'
$outputTopic = 'network.enriched.v1'
$failureTopic = 'network.failed.v1'

function Read-LabDb([string]$sql) {
    docker @compose exec -T postgres psql -X -qAt -v ON_ERROR_STOP=1 -U telemetry -c $sql
}
function Wait-Publications([int]$target) {
    $timer = [Diagnostics.Stopwatch]::StartNew()
    do {
        $seen = Read-LabDb 'SELECT count(*) FROM event_outbox WHERE published_at IS NOT NULL'
        if ([int]$seen -eq $target) { return }
        if ([int]$seen -gt $target) { throw "Unexpected outbox count $seen" }
        Start-Sleep -Seconds 2
    } while ($timer.Elapsed.TotalSeconds -lt 150)
    throw "Timeout waiting for $target published rows. Observed $seen."
}
function Write-Burst([string[]]$values) {
    $values | docker @compose @broker /opt/kafka/bin/kafka-console-producer.sh @boot --topic $inputTopic --command-property acks=all
}
function Read-KafkaTimes([string]$topic,[int]$count) {
    $messages = docker @compose @broker /opt/kafka/bin/kafka-console-consumer.sh @boot --topic $topic --from-beginning --timeout-ms 30000 --max-messages $count --command-property group.protocol=classic --formatter-property print.timestamp=true --formatter-property 'key.separator=|'
    $table = @{}
    $total = 0
    foreach ($line in $messages) {
        if ($line -like 'The consumer rebalance protocol (KIP-848)*') { continue }
        if ($line -cnotmatch '^CreateTime:(\d+)[|\s]+(\{.+\})\s*$') { throw "Unknown Kafka timestamp format in $topic." }
        $ms = [long]$Matches[1]
        $event = ConvertFrom-Json -InputObject $Matches[2]
        $id = $event.eventId
        if ($event.latencyMs -ne 325 -or $event.deviceId.ToUpperInvariant() -cne 'ONT-07') { throw 'Incorrect fixture data.' }
        if ($topic -ceq $outputTopic -and ($event.region -cne 'MG' -or $event.team -cne 'NOC-SOUTH' -or $event.status -cne 'DEGRADED')) { throw 'Incorrect enrichment.' }
        if ($table.ContainsKey($id)) { $table[$id].copies += 1 }
        else { $table[$id] = @{ms=$ms; copies=1} }
        $total++
    }
    if ($total -ne $count) { throw "Missing Kafka records on $topic." }
    return $table
}
function Measure-IdleClaims([int]$expected) {
    # The previous offset and payload checks give the publisher time to reach steady idle.
    $probe = @'
SELECT round(extract(epoch FROM clock_timestamp())*1000)::bigint,
       sum(calls)::bigint, sum(rows)::bigint, count(*),
       (SELECT count(*) FROM event_outbox WHERE published_at IS NULL),
       (SELECT count(*) FROM event_outbox WHERE published_at IS NOT NULL)
FROM pg_stat_statements
WHERE query LIKE 'UPDATE event_outbox SET available_at%SKIP LOCKED%'
  AND dbid = (SELECT oid FROM pg_database WHERE datname=current_database())
'@
    $points = @(Read-LabDb "$probe; SELECT pg_sleep(60); $probe;" | Where-Object { $_ -match '^\d+\|' })
    if ($points.Count -ne 2) { throw 'Expected two idle snapshots.' }
    foreach ($snapshot in $points) {
        $parts = @($snapshot -split '\|')
        if ($parts.Count -ne 6 -or [long]$parts[1] -lt 1 -or [long]$parts[2] -ne $expected -or
            $parts[3] -ne '1' -or $parts[4] -ne '0' -or [long]$parts[5] -ne $expected) {
            throw "Invalid claim counter or unprocessed data at snapshot $snapshot"
        }
    }
    $start = @($points[0] -split '\|')
    $end = @($points[1] -split '\|')
    $duration = [long]$end[0] - [long]$start[0]
    $attempts = [long]$end[1] - [long]$start[1]
    if ($attempts -le 0 -or $duration -lt 59990 -or $duration -gt 62000) { throw 'Invalid idle observation window.' }
    $idle = [pscustomobject]@{
        variant=$Variant;start_ms=$start[0];end_ms=$end[0];elapsed_ms=$duration
        first_calls=$start[1];last_calls=$end[1];idle_calls=$attempts;affected_rows=([long]$end[2]-[long]$start[2])
    }
    $idle | Export-Csv -LiteralPath (Join-Path $out 'idle.csv') -Encoding utf8
    Write-Host "PASS | $attempts idle claims in $duration ms with zero rows affected"
}
try {
    Write-Host "SNAPSHOT $ref | $project"
    git -C $local archive --format=zip "--output=$archive" $ref
    [IO.Compression.ZipFile]::ExtractToDirectory($archive,$src)
    Push-Location -LiteralPath $src
    $entered = $true
    if ($Variant -eq 'Fixed50') {
        # Change one timer in the extracted baseline. Never edit the clone.
        $publisher = Join-Path $src 'src/main/kotlin/dev/pedro/network/OutboxPublisher.kt'
        $body = [IO.File]::ReadAllText($publisher)
        $line = '@Scheduled(fixedDelay = 500)'
        if ([regex]::Matches($body,[regex]::Escape($line)).Count -ne 1) { throw 'Unexpected baseline.' }
        [IO.File]::WriteAllText($publisher,$body.Replace($line,'@Scheduled(fixedDelay = 50)'),[Text.UTF8Encoding]::new($false))
    }
    Write-Host "VARIANT | $Variant"
    $env:LAB_DB_PASSWORD = [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32))
    $override = "services:`n  postgres:`n    command: ['postgres','-c','shared_preload_libraries=pg_stat_statements']`n"
    [IO.File]::WriteAllText((Join-Path $src 'measure.yaml'),$override,[Text.UTF8Encoding]::new($false))
    $compose += @('--file','measure.yaml')
    docker @compose config --quiet
    $build = @('-B','-ntp','-C','-DfailIfNoTests=true','clean','verify')
    $pull = @()
    if ($Offline) { $build = @('-o') + $build; $pull = @('--pull','never') }
    mvn @build
    $started = $true
    docker @compose up -d --wait --wait-timeout 150 @pull kafka postgres directory
    Read-LabDb 'CREATE EXTENSION pg_stat_statements' | Out-Null
    foreach ($topic in @($inputTopic,$outputTopic,$failureTopic)) {
        docker @compose @broker /opt/kafka/bin/kafka-topics.sh @boot --create --topic $topic --partitions 1 --replication-factor 1
    }
    docker @compose up -d --build --no-deps worker
    # The application initializes the schema after the container starts.
    $startup = [Diagnostics.Stopwatch]::StartNew()
    while ((Read-LabDb "SELECT to_regclass('public.event_outbox') IS NOT NULL") -cne 't') {
        if ($startup.Elapsed.TotalSeconds -gt 90) { throw 'The worker did not initialize the outbox.' }
        Start-Sleep -Milliseconds 750
    }
    $template = '{"eventId":"ID","deviceId":"ont-07","latencyMs":325}'
    Write-Burst @($template.Replace('ID','warmup'))
    Wait-Publications 1
    Write-Host 'READY | Warm-up completed'
    foreach ($run in 1..$repeats) {
        $unique = @(1..$n | ForEach-Object { $template.Replace('ID',('b{0}-{1:000}' -f $run,$_)) })
        $replayed = @($unique[0..($duplicates-1)])
        Write-Burst ($unique + $replayed)
        Wait-Publications (1 + $run*$n)
        Write-Host "DRAINED | burst $run"
    }
    $expected = 1 + $n*$repeats
    $inCount = $expected + $duplicates*$repeats
    $offsets = @(docker @compose @broker /opt/kafka/bin/kafka-get-offsets.sh @boot --topic 'network.*')
    foreach ($row in @("network.readings.v1:0:$inCount","network.enriched.v1:0:$expected","network.failed.v1:0:0")) {
        if ($offsets -cnotcontains $row) { throw "Missing expected offset $row" }
    }
    $arrivals = Read-KafkaTimes $inputTopic $inCount
    $departures = Read-KafkaTimes $outputTopic $expected
    $markers = @{}
    $records = Read-LabDb "SELECT event_id, round(extract(epoch FROM published_at)*1000)::bigint FROM event_outbox WHERE published_at IS NOT NULL"
    foreach ($record in $records) {
        $id,$ms = $record -split '\|',2
        $markers[$id] = [long]$ms
    }
    $readings = Read-LabDb "SELECT count(*) FROM network_reading WHERE team='NOC-SOUTH' AND region='MG'"
    if ($arrivals.Count -ne $expected -or $departures.Count -ne $expected -or $markers.Count -ne $expected -or [int]$readings -ne $expected) { throw 'Unexpected number of distinct IDs.' }
    $calls = @(docker @compose logs --no-color directory | Select-String 'GET /devices/ONT-07')
    if ($calls.Count -ne ($expected + 1) -or $calls[0].Line -notmatch ' 503 ' -or $calls[1].Line -notmatch ' 200 ') { throw 'Unexpected HTTP calls.' }
    $data = foreach ($run in 1..$repeats) {
        foreach ($index in 1..$n) {
            $id = 'b{0}-{1:000}' -f $run,$index
            $copies = if ($index -le $duplicates) { 2 } else { 1 }
            if ($arrivals[$id].copies -ne $copies -or $departures[$id].copies -ne 1 -or !$markers.ContainsKey($id)) { throw "Unexpected replay for $id." }
            $inMs = $arrivals[$id].ms
            $outMs = $departures[$id].ms
            $marked = $markers[$id]
            if ($inMs -gt $outMs -or $outMs -gt ($marked+1)) { throw "Clock anomaly for $id." }
            [pscustomobject]@{burst=$run;event_id=$id;inputs=$copies;outputs=$departures[$id].copies;first_input_ms=$inMs;outgoing_ms=$outMs;sql_marker_ms=$marked;to_outgoing_ms=$outMs-$inMs;to_marker_ms=$marked-$inMs}
        }
    }
    $data | Export-Csv -LiteralPath (Join-Path $out 'events.csv') -Encoding utf8
    $stats = foreach ($run in 1..$repeats) {
        $sample = @($data | Where-Object { $_.burst -eq $run })
        $elapsed = @($sample.to_marker_ms | Sort-Object)
        $inbound = @($sample.first_input_ms | Sort-Object)
        $published = @($sample.sql_marker_ms | Sort-Object)
        $span = $published[-1] - $published[0]
        if ($span -le 0) { throw 'Cannot estimate a drain rate from a zero marker span.' }
        [pscustomobject]@{
            burst=$run;inputs=$n+$duplicates;outputs=$n;first_inputs_span_ms=$inbound[-1]-$inbound[0]
            p50_ms=$elapsed[[math]::Ceiling($n*.5)-1];p95_ms=$elapsed[[math]::Ceiling($n*.95)-1]
            last_marker_ms=$published[-1]-$inbound[0];intervals=$n-1;publication_span_ms=$span
            observed_rate_per_s=(($n-1)*1000/$span).ToString('F4',[Globalization.CultureInfo]::InvariantCulture)
        }
    }
    $stats | Export-Csv -LiteralPath (Join-Path $out 'summary.csv') -Encoding utf8
    $stats | ConvertTo-Json -Compress | Write-Host
    Measure-IdleClaims $expected
    Write-Host "RESULTS | $out"
    Write-Host "PASS | $inCount Kafka inputs | $expected distinct | $expected published | 0 failures | $($calls.Count) HTTP requests | Includes 1 warm-up"
} finally {
    try {
        if ($started) { docker @compose down --volumes --rmi local --timeout 15 }
    } finally {
        $env:LAB_DB_PASSWORD = $old
        if ($entered) { Pop-Location }
        $dir = Get-Item -LiteralPath $root -Force
        if ($dir.FullName -ceq [IO.Path]::GetFullPath($work) -and $dir.Parent.FullName -ceq [IO.Path]::TrimEndingDirectorySeparator([IO.Path]::GetFullPath([IO.Path]::GetTempPath())) -and $dir.Name -cmatch '^enrichment-bench-[a-f0-9]{32}$' -and !($dir.Attributes -band [IO.FileAttributes]::ReparsePoint) -and !(Get-ChildItem -LiteralPath $dir.FullName -Attributes ReparsePoint -Recurse -Force)) {
            Remove-Item -LiteralPath $dir.FullName -Recurse -Force
        }
    }
}
