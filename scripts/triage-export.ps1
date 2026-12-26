function Invoke-MetricObservation([string]$Window) {
    $java = 'java'
    if ($env:JAVA_HOME) {
        $binary = $IsWindows ? 'java.exe' : 'java'
        $java = Join-Path $env:JAVA_HOME "bin/$binary"
    }
    # Only the supplied local JAR reads this allowlisted capture. It has no worker credentials.
    $payload = '{"version":1,"windows":[' + $Window + ']}'
    $dbSecret, $dashboardSecret = $env:LAB_DB_PASSWORD, $env:LAB_GRAFANA_PASSWORD
    try {
        $env:LAB_DB_PASSWORD = $null
        $env:LAB_GRAFANA_PASSWORD = $null
        $response = $payload | & $java -jar $TriageJar observe $TriageEngine
    } finally {
        $env:LAB_DB_PASSWORD, $env:LAB_GRAFANA_PASSWORD = $dbSecret, $dashboardSecret
    }
    $report = $response | ConvertFrom-Json
    $item = $report.predictions[0].decision
    if ($report.mode -cne 'LIVE' -or $report.predictions.Count -ne 1 -or !$item.humanReviewRequired) {
        throw 'Expected one decision requiring human review.'
    }
    $response | Set-Content -LiteralPath "target/observation-$TriageEngine.json" -Encoding utf8NoBOM
    Write-Host "Observation | $($report.implementation) | $($item.signal) | $($item.runbook) | human review required"
    if ($Monitoring -eq 'Check' -and ($item.signal -cne 'QUARANTINE' -or !$item.routed -or
        $item.runbook -cne 'DEAD_LETTER' -or $report.engineCalls -ne 1 -or $report.failedCalls -ne 0)) {
        throw 'Unexpected live quarantine result. Inspect the observation report.'
    }
}

# The collector runs inside the private directory container while the existing recovery test runs.
# Each line contains an allowlisted window. Only these numeric samples leave the Docker network.
function Wait-MetricWindow([System.Management.Automation.Job]$Job, [int]$Count) {
    $timer = [Diagnostics.Stopwatch]::StartNew()
    while ($timer.Elapsed.TotalSeconds -lt 90) {
        $captured = @(Receive-Job -Job $Job -Keep)
        if ($captured.Count -ge $Count) { return }
        if ($Job.State -in @('Stopped', 'Failed', 'Completed')) { break }
        Start-Sleep -Milliseconds 350
    }
    throw "Missing Prometheus window $Count (collector $($Job.State))."
}

function Test-TriageExport {
    $job = Start-Job -WorkingDirectory $PWD.Path -ScriptBlock {
        $ErrorActionPreference = 'Stop'
        $PSNativeCommandUseErrorActionPreference = $true
        $options = $using:compose
        Get-Content -LiteralPath scripts/prometheus_windows.py -Raw |
            docker @options exec -T directory python -B -u - --exercise
    }
    try {
        Wait-MetricWindow $job 1
        Test-PostAckRecovery
        Wait-MetricWindow $job 2

        # Keep the first four inputs and the six recovery checkpoints intact.
        $producer = @('/opt/kafka/bin/kafka-console-producer.sh') + $bootstrap +
            @('--topic', 'network.readings.v1', '--command-property', 'acks=all')
        # Reuse an ID with different data. The worker emits pointers after its regular retries.
        1..12 | ForEach-Object { $conflict } | docker @compose @broker @producer
        if ($TriageJar) {
            Wait-MetricWindow $job 3
            $active = @(Receive-Job -Job $job -Keep)[2]
            Invoke-MetricObservation $active
        }
        Wait-MetricWindow $job 4

        # The local HTTP fixture deliberately exceeds the client's three-second deadline.
        '{"eventId":"slow-01","deviceId":"ONT-SLOW","latencyMs":100}' |
            docker @compose @broker @producer
        Wait-MetricWindow $job 6
        $lines = @(Receive-Job -Job $job -Wait)
        if ($job.State -ne 'Completed' -or $lines.Count -ne 6) { throw 'Incomplete metric capture.' }
        $windows = @($lines | ForEach-Object { $_ | ConvertFrom-Json -AsHashtable })
        foreach ($window in $windows) {
            if ($window.samples.Count -ne 3) { throw 'Expected three samples per window.' }
        }
        $document = [ordered]@{ version = 1; windows = $windows } | ConvertTo-Json -Depth 6 -Compress
        ($document + "`n") | Set-Content -LiteralPath 'target/triage-windows.json' -Encoding utf8NoBOM -NoNewline
        Write-Host 'PASS | Prometheus export | 6 windows x 3 scrapes | quarantine and timeout isolated'
    } finally {
        Remove-Job -Job $job -Force
    }
}
