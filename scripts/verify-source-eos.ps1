param([switch]$AtLeastOnce)
$ErrorActionPreference = 'Stop'
$compose = Join-Path $PSScriptRoot '../infra/compose.source-eos.yaml'
$root = Join-Path $PSScriptRoot '..'
$project = "source-eos-$([guid]::NewGuid().ToString('N').Substring(0,12))"
$port = if ($env:SOURCE_EOS_PORT) { $env:SOURCE_EOS_PORT } else { 18085 }
$base = "http://127.0.0.1:$port"
$uri = "$base/connectors/lab-source-eos"
$topic = 'source-eos.shop.orders'
$previousMode = $env:SOURCE_EOS_SUPPORT
$env:SOURCE_EOS_SUPPORT = if ($AtLeastOnce) { 'disabled' } else { 'enabled' }

function Invoke-Lab([string[]]$Arguments) {
    $result = docker compose -p $project -f $compose @Arguments
    if ($LASTEXITCODE -ne 0) { throw "Compose lab command failed: $($Arguments[0])" }
    return $result
}

function Wait-ForTask {
    $deadline = [DateTime]::UtcNow.AddSeconds(45)
    do {
        try {
            $status = Invoke-RestMethod "$uri/status" -TimeoutSec 3
        } catch {
            $status = $null
        }
        if ($status.tasks.state -contains 'FAILED') { throw ($status | ConvertTo-Json -Depth 6) }
        if ($status.tasks.state -contains 'RUNNING') { return }
        if ([DateTime]::UtcNow -ge $deadline) { throw 'Source EOS task did not start' }
        Start-Sleep -Milliseconds 500
    } while ($true)
}

function New-Order([guid]$Id) {
    Invoke-Lab @('exec','-T','-e','MYSQL_PWD=commerce-lab','mysql','mysql','-ucommerce','shop','-e',
        "INSERT INTO orders (id,amount,currency,version) VALUES ('$Id',10.00,'TWD',1)")
}

function Read-Committed([int]$Count) {
    $result = Invoke-Lab @('exec','-T','kafka','/opt/kafka/bin/kafka-console-consumer.sh',
        '--bootstrap-server','kafka:29092','--topic',$topic,'--partition','0','--offset','earliest',
        '--isolation-level','read_committed','--max-messages',"$Count",'--timeout-ms','20000')
    return $result | ForEach-Object { $_ | ConvertFrom-Json }
}

function Assert-TransactionalBatches {
    $logs = @{}
    foreach ($name in @($topic, 'source-eos-offsets')) {
        $file = "/var/lib/kafka/data/$name-0/00000000000000000000.log"
        $dump = Invoke-Lab @('exec','-T','kafka','/opt/kafka/bin/kafka-dump-log.sh','--files',$file,'--deep-iteration')
        $batches = [regex]::Matches(($dump -join "`n"), 'producerId:\s*(\d+).*isTransactional:\s*true')
        $logs[$name] = @($batches | ForEach-Object { $_.Groups[1].Value } | Select-Object -Unique)
    }
    $shared = @($logs[$topic] | Where-Object { $logs['source-eos-offsets'] -contains $_ })
    if (-not $shared.Count) { throw 'Could not identify transactional batches from the same producer in data and offset logs' }
    $transactionLog = Invoke-Lab @('exec','-T','kafka','/opt/kafka/bin/kafka-dump-log.sh','--files',
        '/var/lib/kafka/data/__transaction_state-0/00000000000000000000.log','--transaction-log-decoder','--deep-iteration')
    $joint = @($transactionLog | Where-Object {
        $_ -match '"transactionStatus":2(?:,|\})' -and $_ -match [regex]::Escape($topic) -and $_ -match 'source-eos-offsets'
    })
    if (-not $joint.Count) { throw 'Transaction coordinator log did not show one commit containing data and source offsets' }
    'A PrepareCommit coordinator record contains both the source data and source offset topics'
}

try {
    Invoke-Lab @('up','-d','--wait','--wait-timeout','150')
    Invoke-Lab @('exec','-T','kafka','/opt/kafka/bin/kafka-topics.sh','--bootstrap-server','kafka:29092',
        '--create','--topic',$topic,'--partitions','1','--replication-factor','1')
    $config = Get-Content -Raw (Join-Path $root 'connectors/raw-cdc.json') | ConvertFrom-Json -AsHashtable
    $config['topic.prefix'] = 'source-eos'
    $config['schema.history.internal.kafka.topic'] = 'source-eos-history'
    if (-not $AtLeastOnce) { $config['exactly.once.support'] = 'required' }
    $config['transaction.boundary'] = 'poll'
    $config['snapshot.mode'] = 'initial'
    $first = [guid]::NewGuid()
    $second = [guid]::NewGuid()
    New-Order $first
    Invoke-RestMethod -Method Put -Uri "$uri/config" -ContentType 'application/json' -Body ($config | ConvertTo-Json -Compress) -TimeoutSec 20 | Out-Null
    Wait-ForTask
    $initial = @(Read-Committed 1)
    if ($initial[0].after.id -ne "$first") { throw 'Initial source record missing' }
    if ($AtLeastOnce) {
        Invoke-Lab @('stop','connect')
        Invoke-Lab @('up','-d','--wait','--wait-timeout','100','connect')
        Wait-ForTask
        $checkpoint = (Invoke-RestMethod "$uri/offsets" -TimeoutSec 5).offsets | Select-Object -First 1
        if (-not $checkpoint.offset.file) { throw 'Baseline checkpoint was not flushed by graceful shutdown' }
        $unflushed = [guid]::NewGuid()
        New-Order $unflushed
        $prefix = @(Read-Committed 2)
        if (($prefix.after.id -join ',') -ne "$first,$unflushed") { throw 'Expected baseline prefix before crash' }
        $position = (Invoke-RestMethod "$uri/offsets" -TimeoutSec 5).offsets | Select-Object -First 1
        if ($position.offset.file -ne $checkpoint.offset.file -or $position.offset.pos -ne $checkpoint.offset.pos) {
            throw 'Baseline source offset already flushed before the crash'
        }
        Invoke-Lab @('kill','-s','SIGKILL','connect')
        New-Order $second
        Invoke-Lab @('up','-d','--wait','--wait-timeout','100','connect')
        Wait-ForTask
        $replayed = @(Read-Committed 4)
        if (($replayed.after.id -join ',') -ne "$first,$unflushed,$unflushed,$second") {
            throw "Expected baseline duplicate after crash, got $($replayed.after.id -join ',')"
        }
        'At-least-once baseline replayed the already visible insert after its unflushed checkpoint was lost'
        return
    }
    $before = (Invoke-RestMethod "$uri/offsets" -TimeoutSec 5).offsets | Select-Object -First 1
    if (-not $before.offset.file) { throw 'Source offset did not become visible with its output' }
    Assert-TransactionalBatches

    Invoke-Lab @('kill','-s','SIGKILL','connect')
    New-Order $second
    Invoke-Lab @('up','-d','--wait','--wait-timeout','100','connect')
    Wait-ForTask
    $records = @(Read-Committed 2)
    if (($records.after.id -join ',') -ne "$first,$second" -or $records[1].op -ne 'c') {
        throw 'Worker restart did not resume with the expected committed insert'
    }
    $after = (Invoke-RestMethod "$uri/offsets" -TimeoutSec 5).offsets | Select-Object -First 1
    if (-not $after.offset.file -or ($after.offset.file -eq $before.offset.file -and
        [long]$after.offset.pos -le [long]$before.offset.pos)) { throw 'Persisted source offset did not advance' }
    Assert-TransactionalBatches
    "Worker restart resumed read_committed with two expected IDs; offset $($before.offset.pos) -> $($after.offset.pos)"
} finally {
    try { Invoke-Lab @('down','--volumes') } finally { $env:SOURCE_EOS_SUPPORT = $previousMode }
}
