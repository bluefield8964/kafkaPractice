$ErrorActionPreference = 'Stop'
$project = "producer-retry-$([guid]::NewGuid().ToString('N').Substring(0,12))"
$root = Join-Path $PSScriptRoot '..'
$base = Join-Path $root 'infra/compose.yaml'
$override = Join-Path $root 'infra/compose.producer-retry.yaml'
$compose = @('compose','-p',$project,'-f',$base,'-f',$override)
Push-Location $root
try {
    docker @compose up -d --wait --wait-timeout 90 kafka
    if ($LASTEXITCODE -ne 0) { throw 'Retry lab broker did not start' }
    mvn -q -pl producer-consumer-labs compile exec:java '-Dexec.args=producer-retry' | Tee-Object -Variable results
    if ($LASTEXITCODE -ne 0) { throw 'Producer retry lab failed' }
    foreach ($enabled in @($false, $true)) {
        $mode = "$enabled".ToLowerInvariant()
        $line = $results | Where-Object { $_ -match "^topic=(lab\.producer\.retry\.[a-f0-9-]+); idempotence=$mode;" }
        if (@($line).Count -ne 1) { throw "Missing unique result for idempotence=$mode" }
        $topic = [regex]::Match($line, '^topic=([^;]+);').Groups[1].Value
        $file = "/var/lib/kafka/data/$topic-0/00000000000000000000.log"
        $dump = docker @compose exec -T kafka /opt/kafka/bin/kafka-dump-log.sh --files $file --deep-iteration
        if ($LASTEXITCODE -ne 0) { throw "Could not inspect $topic" }
        $headers = @([regex]::Matches(($dump -join "`n"),
            'baseOffset: (\d+).*?baseSequence: (-?\d+).*?producerId: (-?\d+) producerEpoch: (-?\d+)'))
        if ($headers.Count -ne 2 -or $headers[0].Groups[1].Value -ne '0' -or $headers[1].Groups[1].Value -ne '1') {
            throw "Unexpected log batches: $dump"
        }
        $producerId = [long]$headers[0].Groups[3].Value
        $epoch = [int]$headers[0].Groups[4].Value
        $sequences = ($headers | ForEach-Object { $_.Groups[2].Value }) -join ','
        if ($headers[1].Groups[3].Value -ne "$producerId" -or $headers[1].Groups[4].Value -ne "$epoch" -or
            ($enabled -and ($producerId -lt 0 -or $epoch -lt 0 -or $sequences -ne '0,1')) -or
            (-not $enabled -and ($producerId -ne -1 -or $epoch -ne -1 -or $sequences -ne '-1,-1'))) {
            throw "Unexpected producer batch metadata: $dump"
        }
        "idempotence=$mode; log batch producerId=$producerId producerEpoch=$epoch baseSequences=$sequences"
    }
} finally {
    try {
        docker @compose down --volumes
        if ($LASTEXITCODE -ne 0) { throw 'Retry lab cleanup failed' }
    } finally {
        Pop-Location
    }
}
