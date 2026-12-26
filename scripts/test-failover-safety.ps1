#Requires -Version 7.4
# Exercise the host guard offline. No Docker daemon, database or test framework is required.
Set-StrictMode -Version 3.0
$ErrorActionPreference = 'Stop'
. "$PSScriptRoot/failover-shared.ps1"

$Mode = 'crash'
$Continuous = $true
$project = 'enrichment-ha-simulated'
$socket = 'unix:///var/run/docker.sock'
$containers = @{ 'worker-a' = 'a' * 64; 'worker-b' = 'b' * 64 }
$target = $containers['worker-b']
$events = [Collections.Generic.List[string]]::new()

function script:docker {
    if ($args[0] -ceq 'context') {
        if ($args[1] -ceq 'show') { return 'simulated' }
        if ($case -ceq 'remote-context') { return 'ssh://remote.example' }
        if ($case -ceq 'remote-pipe') { return 'npipe:////remote/pipe/docker_engine' }
        return $socket
    }
    if ($args[0] -cne '--host' -or $args[1] -cne $socket) { throw 'Unpinned Docker command.' }
    switch ($args[2]) {
        'inspect' {
            if ($args[-1] -cne $target) { throw 'Inspected the wrong container.' }
            if ($args[-2] -match 'OOMKilled') { return 'exited false 137 2026-01-01T12:00:00.123456789Z' }
            $events.Add('inspect')
            $label = $case -ceq 'wrong-project' ? 'unrelated' : $project
            return "$target /$project-worker-b $label worker true"
        }
        'compose' {
            if ($args[-1] -match 'SET requested_at') {
                $events.Add('request')
                if ($case -ceq 'expired-lease') { return } # SQL guard updated zero rows.
            } elseif ($args[-1] -match 'SET killed_at') { $events.Add('record') }
            else { throw 'Unexpected SQL.' }
            return 'worker-b'
        }
        'kill' {
            $events.Add('kill')
            if (($args[3..5] -join ' ') -cne "--signal KILL $target") { throw 'Wrong signal or container.' }
        }
        default { throw 'Unexpected Docker command.' }
    }
}

if ((Get-Command docker).CommandType -ne 'Function') { throw 'Docker mock is not active.' }
# Exact traces prove that no rejected case reached the signal, even if it threw afterwards.
$checks = [ordered]@{
    'remote-host'    = @('Use local Docker.', '')
    'remote-context' = @('Use local Docker.', '')
    'remote-pipe'    = @('Use local Docker.', '')
    'non-worker'     = @('Invalid worker at the gate.', '')
    'wrong-project'  = @('Refusing to stop an unverified worker.', 'inspect')
    'expired-lease'  = @('No active, unconfirmed first lease at stop request.', 'inspect,request')
    'verified'       = @($null, 'inspect,request,kill,record')
}
$previous = $env:DOCKER_HOST
try {
    foreach ($case in $checks.Keys) {
        $events.Clear()
        $env:DOCKER_HOST = $case -ceq 'remote-host' ? 'tcp://remote.example:2375' : $null
        $role = $case -ceq 'non-worker' ? 'probe' : 'worker-b'
        $failure = $null
        try {
            $endpoint = Get-LocalDockerEndpoint
            $compose = @('--host',$endpoint,'compose')
            $code = Stop-GatedWorker $role 6>$null
            if ($code -ne 137) { throw 'Missing exit code 137.' }
        } catch { $failure = $_.Exception.Message }
        $expectedError, $trace = $checks[$case]
        if ($failure -cne $expectedError -or ($events -join ',') -cne $trace) {
            throw "FAIL | $case | events=$($events -join ',') | $failure"
        }
    }
} finally { $env:DOCKER_HOST = $previous }
Write-Host "PASS | $($checks.Count) failover host safety tests | simulated Docker"
