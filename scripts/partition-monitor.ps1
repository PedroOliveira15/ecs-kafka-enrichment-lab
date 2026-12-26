# These helpers run only for the opt-in two-worker partition exercise.
function Invoke-PartitionTriage {
    $payload = Get-Content -LiteralPath 'scripts/partition_scrapes.py' -Raw |
        docker @compose exec -T directory python -B - --live
    $inputPath = Join-Path $outDir "live-$Pair.json"
    $payload | Set-Content -LiteralPath $inputPath -Encoding utf8NoBOM -NoNewline
    # Send exact bytes to a separate JVM. Neither database nor dashboard credentials cross this boundary.
    $java = if ($env:JAVA_HOME) { Join-Path $env:JAVA_HOME ($IsWindows ? 'bin/java.exe' : 'bin/java') } else { 'java' }
    $info = [Diagnostics.ProcessStartInfo]::new($java)
    $info.UseShellExecute = $false
    $info.RedirectStandardInput = $true
    $info.RedirectStandardOutput = $true
    $info.RedirectStandardError = $true
    foreach ($argument in @('-jar',$TriageJar,'observe-partitions',$TriageEngine)) { $info.ArgumentList.Add($argument) }
    # Omit inherited cloud, JVM, proxy and application options. The trusted local JAR needs no credentials.
    $info.Environment.Clear()
    foreach ($key in @('SystemRoot','WINDIR','PATH','JAVA_HOME','LANG','LC_ALL','TEMP','TMP','TMPDIR','TRIAGE_OLLAMA_PORT')) {
        $value = [Environment]::GetEnvironmentVariable($key)
        if ($null -ne $value) { $info.Environment[$key] = $value }
    }
    $job = [Diagnostics.Process]::Start($info)
    try {
        $output = $job.StandardOutput.ReadToEndAsync()
        $errors = $job.StandardError.ReadToEndAsync()
        $bytes = [IO.File]::ReadAllBytes($inputPath)
        $job.StandardInput.BaseStream.Write($bytes, 0, $bytes.Length)
        $job.StandardInput.Close()
        if (!$job.WaitForExit(50000)) {
            $job.Kill()
            throw 'Local triage exceeded its deadline.'
        }
        if ($job.ExitCode -ne 0) { throw 'Local triage failed. No fallback or automated action.' }
        $response = $output.GetAwaiter().GetResult()
        $report = $response | ConvertFrom-Json
    } finally {
        $job.Dispose()
    }
    $decision = $report.predictions[0].decision
    $digest = (Get-FileHash -LiteralPath $inputPath -Algorithm SHA256).Hash.ToLowerInvariant()
    if ($report.inputSha256 -cne $digest -or $report.mode -cne 'LIVE' -or
        $report.predictions.Count -ne 1 -or !$decision.humanReviewRequired -or
        $report.failedCalls -ne 0 -or !$decision.routed -or $report.engineCalls -ne 1 -or
        $decision.runbook -cnotin @('REVIEW','QUEUE_BACKLOG')) { throw 'Invalid live partition decision.' }
    $response.Trim() | Set-Content -LiteralPath (Join-Path $outDir "live-$Pair-$TriageEngine.json") -Encoding utf8NoBOM
    Write-Host "Live | $($report.implementation) | $($decision.signal) | $($decision.runbook) | operator review"
}

function Save-PartitionObservation([System.Collections.IDictionary]$Row) {
    $json = Get-Content -LiteralPath 'scripts/partition_scrapes.py' -Raw |
        docker @compose exec -T -e LAB_GRAFANA_PASSWORD directory python -B - --history $Row.originMs ($Row.inputEnd -join ',')
    $history = $json | ConvertFrom-Json -AsHashtable
    $history['pause'] = $null
    if ($ShortPause) {
        $pauses = @(foreach ($role in 'worker-a','worker-b') {
            docker --host $endpoint logs $containers[$role] 2>$null |
                Where-Object { $_ -cmatch '^PARTITION_PAUSE [0-9]{13} [0-9]{13}$' }
        })
        if ($pauses.Count -ne 1) { throw 'Expected one bounded interceptor pause.' }
        $history['pause'] = @($pauses[0].Split(' ')[1..2] | ForEach-Object { [long]$_ })
    }
    $Row['observation'] = $history
    Write-Host "Prometheus | $($history.scrapes.Count) raw scrapes | $($history.evaluations.Count) evaluations | $($history.panels) panels"
}

function Test-PartitionRules {
    $path = (Resolve-Path -LiteralPath 'monitoring/partitions').Path
    $image = 'prom/prometheus:v3.13.7@sha256:51c6c8c4b7866c76507995b1a16559e32ea8e96a75f77aba60d681ff40a973b9'
    docker --host $endpoint run --rm --network none --user 65534:65534 --cap-drop ALL --security-opt no-new-privileges `
        --read-only --tmpfs /tmp:rw,noexec,nosuid,nodev,mode=0700,uid=65534,gid=65534,size=96m `
        --volume "${path}:/etc/prometheus:ro" --workdir /etc/prometheus --entrypoint /bin/promtool `
        $image test rules rule-tests.yml
}
