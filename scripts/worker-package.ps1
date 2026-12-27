function Test-WorkerPackage {
    # Never ship the SQL triggers or the test consumer in the runnable image.
    $jar = [IO.Compression.ZipFile]::OpenRead((Resolve-Path -LiteralPath 'target/network-worker.jar').Path)
    try {
        $forbidden = @('inbox.sql', 'recovery.sql', 'recovery-logback.xml', 'failover.sql')
        foreach ($entry in $jar.Entries) {
            if ($entry.Name -in $forbidden -or $entry.FullName -match '/dev/pedro/(failover|rollout)/' -or
                $entry.Name -match '^(Rollout|ReadingInbox|RecoveryProbe|RecoveryFixture|Failover|PartitionObserver|PartitionMetrics|PartitionReader|GroupOffsets).*\.class$') {
                throw 'Test-only recovery code was packaged with the worker.'
            }
        }
    } finally {
        $jar.Dispose()
    }
}
