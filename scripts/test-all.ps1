param([switch]$Live)
$ErrorActionPreference = 'Stop'
Push-Location (Join-Path $PSScriptRoot '..')
try {
    mvn -B -ntp verify
    if ($LASTEXITCODE -ne 0) { throw 'Maven verification failed' }
    $profiles = @(
        @('compose.yaml'),
        @('compose.yaml', 'compose.connect-ha.yaml'),
        @('compose.yaml', 'compose.producer-retry.yaml'),
        @('compose.ha.yaml', 'compose.rack.yaml'),
        @('compose.isr.yaml'),
        @('compose.monitor.yaml'),
        @('compose.security.yaml'),
        @('compose.source-eos.yaml'),
        @('compose.storage.yaml'),
        @('compose.mirror.yaml')
    )
    foreach ($profile in $profiles) {
        $composeArgs = foreach ($file in $profile) { '-f'; "infra/$file" }
        $validationArgs = @('config', '--quiet')
        if ($profile -eq 'compose.security.yaml') { $validationArgs += '--no-interpolate' }
        docker compose @composeArgs @validationArgs
        if ($LASTEXITCODE -ne 0) { throw "Compose validation failed: $profile" }
    }
    if ($Live) {
        & "$PSScriptRoot/verify-mirror-maker.ps1"
        & "$PSScriptRoot/verify-topic-catalog.ps1"
        & "$PSScriptRoot/verify-order.ps1"
        & "$PSScriptRoot/verify-outbox-recovery.ps1"
        & "$PSScriptRoot/cdc-demo.ps1"
        & "$PSScriptRoot/verify-saga.ps1"
        & "$PSScriptRoot/verify-payment-outcome.ps1"
        & "$PSScriptRoot/verify-reliability.ps1"
        & "$PSScriptRoot/verify-dlt-outage.ps1"
        & "$PSScriptRoot/verify-ordered.ps1"
        & "$PSScriptRoot/verify-ordered.ps1" -ExpandLab
        & "$PSScriptRoot/schema-evolution.ps1"
        & "$PSScriptRoot/verify-cdc-ddl.ps1"
        & "$PSScriptRoot/verify-streams-restore.ps1"
        mvn -q -pl streams-analytics compile exec:java "-Dexec.mainClass=lab.commerce.streams.CopartitionLab"
        if ($LASTEXITCODE -ne 0) { throw 'Streams co-partition verification failed' }
        foreach ($lab in @('partitions', 'partition-routing', 'async-order', 'offset-lookup', 'topic-admin', 'consumer-commits', 'consumer-fetch', 'hot-key', 'db-batch', 'consumer-groups', 'consumer-recovery', 'producer-limits', 'transactions', 'transactional-pipeline', 'db-commit-crash', 'offset-commit-crash', 'nonblocking-retry', 'backpressure', 'backpressure-multi', 'backpressure-lock', 'backpressure-disconnect', 'dossier-p0')) {
            mvn -q -pl producer-consumer-labs compile exec:java "-Dexec.args=$lab"
            if ($LASTEXITCODE -ne 0) { throw "$lab failed" }
        }
    }
} finally {
    Pop-Location
}
