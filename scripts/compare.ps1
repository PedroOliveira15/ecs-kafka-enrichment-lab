#Requires -Version 7.4
param([string]$Root = (Join-Path (Split-Path -Parent $PSScriptRoot) 'docs/benchmarks'))

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

function Read-Experiment([string]$name) {
    $folder = Join-Path $Root $name
    $events = @(Import-Csv -LiteralPath (Join-Path $folder 'events.csv'))
    $report = @(Import-Csv -LiteralPath (Join-Path $folder 'summary.csv'))
    $checks = @(Import-Csv -LiteralPath (Join-Path $folder 'idle.csv'))
    if ($events.Count -ne 180 -or $report.Count -ne 3 -or $checks.Count -ne 1) {
        throw "Incomplete evidence for $name"
    }

    $idle = $checks[0]
    $window = [long]$idle.end_ms - [long]$idle.start_ms
    $calls = [long]$idle.last_calls - [long]$idle.first_calls
    if ($idle.variant -cne $name -or $window -ne [long]$idle.elapsed_ms -or
        $window -lt 59990 -or $window -gt 62000 -or $calls -ne [long]$idle.idle_calls -or
        $calls -le 0 -or [int]$idle.affected_rows -ne 0) { throw "Invalid idle counters for $name" }

    $percentiles = foreach ($burst in 1..3) {
        $sample = @($events | Where-Object { [int]$_.burst -eq $burst } | Sort-Object event_id)
        $summary = $report[$burst - 1]
        if ($sample.Count -ne 60 -or [int]$summary.burst -ne $burst -or [int]$summary.inputs -ne 66 -or
            [int]$summary.outputs -ne 60) { throw "Incomplete burst $burst for $name" }

        $delays = for ($i = 1; $i -le $sample.Count; $i++) {
            $event = $sample[$i - 1]
            $key = 'b{0}-{1:000}' -f $burst, $i
            $copies = if ($i -le 6) { 2 } else { 1 }
            $inputTime = [long]$event.first_input_ms
            $outputTime = [long]$event.outgoing_ms
            $marker = [long]$event.sql_marker_ms
            if ($event.event_id -cne $key -or [int]$event.inputs -ne $copies -or [int]$event.outputs -ne 1 -or
                $inputTime -gt $outputTime -or $outputTime -gt $marker + 1 -or
                $outputTime - $inputTime -ne [long]$event.to_outgoing_ms -or
                $marker - $inputTime -ne [long]$event.to_marker_ms) { throw "Inconsistent event $key for $name" }
            $marker - $inputTime
        }

        $ranked = @($delays | Sort-Object)
        $times = @($sample.first_input_ms | ForEach-Object { [long]$_ } | Sort-Object)
        $markers = @($sample.sql_marker_ms | ForEach-Object { [long]$_ } | Sort-Object)
        $span = $markers[-1] - $markers[0]
        $rate = [double]::Parse($summary.observed_rate_per_s, [Globalization.CultureInfo]::InvariantCulture)
        if ($ranked[29] -ne [long]$summary.p50_ms -or $ranked[56] -ne [long]$summary.p95_ms -or
            $markers[-1] - $times[0] -ne [long]$summary.last_marker_ms -or
            $times[-1] - $times[0] -ne [long]$summary.first_inputs_span_ms -or
            $span -le 0 -or $span -ne [long]$summary.publication_span_ms -or
            [int]$summary.intervals -ne 59 -or ![double]::IsFinite($rate) -or
            [math]::Abs(59000.0 / $span - $rate) -gt 0.000051) { throw "Summary mismatch in $name burst $burst" }
        $ranked[56]
    }
    $median = @($percentiles | Sort-Object)[1]
    Write-Host "PASS | $name | 198 inputs | 180 distinct outputs | median burst p95 $median ms | $calls idle claims in $window ms"
}

foreach ($variant in @('Original','Fixed50','Adaptive')) { Read-Experiment $variant }
