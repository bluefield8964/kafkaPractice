$ErrorActionPreference = 'Stop'
$project = "kafka-rack-$([guid]::NewGuid().ToString('N').Substring(0,12))"
$base = Join-Path $PSScriptRoot '../infra/compose.ha.yaml'
$racks = Join-Path $PSScriptRoot '../infra/compose.rack.yaml'
$compose = @('compose','-p',$project,'-f',$base,'-f',$racks)
$topic = 'lab-rack'
$bootstrap = 'broker3:29092'
$remotePlan = '/tmp/lab-reassignment.json'

function Invoke-Lab([string[]]$Arguments) {
    $out = docker @compose @Arguments
    if ($LASTEXITCODE -ne 0) { throw "Compose command failed: $($Arguments[0])" }
    return $out
}

function Invoke-Kafka([string]$Tool, [string[]]$Arguments) {
    Invoke-Lab (@('exec','-T','broker3',"/opt/kafka/bin/kafka-$Tool.sh",'--bootstrap-server',$bootstrap) + $Arguments)
}

function Get-PartitionRows {
    Invoke-Kafka 'topics' @('--describe','--topic',$topic) | Where-Object { $_ -match '\bPartition:\s*\d+' }
}

function Wait-UnderReplicated([bool]$Expected) {
    $deadline = [datetime]::UtcNow.AddSeconds(60)
    do {
        $rows = @(Invoke-Kafka 'topics' @('--describe','--topic',$topic,'--under-replicated-partitions') |
            Where-Object { $_ -match '\bPartition:\s*0\b' })
        if (($rows.Count -gt 0) -eq $Expected) { return $rows }
        if ([datetime]::UtcNow -ge $deadline) { throw "Partition 0 URP did not reach expected state $Expected" }
        Start-Sleep -Milliseconds 500
    } while ($true)
}

function Wait-PreferredPartition([string]$TopicName, [string]$Condition) {
    $deadline = [datetime]::UtcNow.AddSeconds(60)
    do {
        $row = Invoke-Kafka 'topics' @('--describe','--topic',$TopicName) |
            Where-Object { $_ -match '\bPartition:\s*0\b' }
        if ($row -match $Condition) { return $row }
        if ([datetime]::UtcNow -ge $deadline) { throw "Preferred leader state did not converge: $row" }
        Start-Sleep -Milliseconds 500
    } while ($true)
}

try {
    Invoke-Lab @('up','-d','--wait','--wait-timeout','120')
    Invoke-Kafka 'topics' @('--create','--topic',$topic,'--partitions','4','--replication-factor','2')
    $rows = @(Get-PartitionRows)
    if ($rows.Count -ne 4) { throw 'Expected four partitions' }
    foreach ($row in $rows) {
        $replicas = [regex]::Match($row,'Replicas:\s*([\d,]+)').Groups[1].Value -split ','
        if ($replicas.Count -ne 2 -or '3' -notin $replicas -or @( $replicas | Where-Object { $_ -in @('1','2') } ).Count -ne 1) {
            throw "Automatic placement did not span both racks: $row"
        }
    }
    $partition = $rows | Where-Object { $_ -match '\bPartition:\s*0\b' }
    $old = [int][regex]::Match($partition,'Replicas:\s*(?:3,)?([12])').Groups[1].Value
    $replacement = 3 - $old
    # Synchronous round-robin production places a fixture in every partition.
    $fixture = @(1..8 | ForEach-Object { "before-reassignment-$_" })
    $producerOutput = $fixture | docker @compose exec -T broker3 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server $bootstrap --topic $topic --sync --producer-property partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner 2>&1
    if ($LASTEXITCODE -ne 0 -or ($producerOutput -join " ") -match "Exception|ERROR") { throw "Fixture producer failed: $producerOutput" }
    $before = Invoke-Kafka 'console-consumer' @('--topic',$topic,'--partition','0','--offset','earliest','--max-messages','1','--timeout-ms','5000')
    if (-not $before) { throw 'Expected a record before reassignment' }

    Invoke-Lab @('stop',"broker$old")
    Wait-UnderReplicated $true
    Invoke-Lab @('up','-d','--wait','--wait-timeout','100',"broker$old")
    Wait-UnderReplicated $false

    $plan = @{ version = 1; partitions = @(@{ topic = $topic; partition = 0; replicas = @(3,$replacement); log_dirs = @('any','any') }) } |
        ConvertTo-Json -Compress -Depth 5
    $plan | docker @compose exec -T broker3 sh -c "cat > $remotePlan"
    if ($LASTEXITCODE -ne 0) { throw 'Could not write reassignment plan' }
    Invoke-Kafka 'reassign-partitions' @('--reassignment-json-file',$remotePlan,'--execute')
    $deadline = [datetime]::UtcNow.AddSeconds(60)
    do {
        $verification = Invoke-Kafka 'reassign-partitions' @('--reassignment-json-file',$remotePlan,'--verify')
        $after = @(Get-PartitionRows | Where-Object { $_ -match '\bPartition:\s*0\b' })
        if (($verification -join ' ') -match 'Reassignment of partition lab-rack-0 is completed\.' -and
            $after -match "Replicas:\s*3,$replacement\s+Isr:\s*(3,$replacement|$replacement,3)\b") { break }
        if ([datetime]::UtcNow -ge $deadline) { throw "Reassignment did not converge: $verification / $after" }
        Start-Sleep -Milliseconds 500
    } while ($true)
    $partition
    $verification
    $after
    $replayed = Invoke-Kafka 'console-consumer' @('--topic',$topic,'--partition','0','--offset','earliest','--max-messages','1','--timeout-ms','5000')
    if (($replayed -join "`n") -ne ($before -join "`n")) { throw 'Pre-move record changed after reassignment' }
    "All four RF2 partitions initially spanned rack-a and rack-b. Partition 0 entered and cleared URP, moved from broker $old to $replacement, and retained its earliest record."

    $leaderTopic = 'lab-preferred'
    Invoke-Kafka 'topics' @('--create','--topic',$leaderTopic,'--replica-assignment','1:2:3,2:3:1,3:1:2')
    $initialLeaders = @(Invoke-Kafka 'topics' @('--describe','--topic',$leaderTopic) |
        ForEach-Object { if ($_ -match 'Partition:\s*(\d+)\s+Leader:\s*(\d+)') { "$($Matches[1]):$($Matches[2])" } })
    if (($initialLeaders -join ',') -ne '0:1,1:2,2:3') { throw "Unexpected initial leaders: $initialLeaders" }

    Invoke-Lab @('stop','broker1')
    $failedOver = Wait-PreferredPartition $leaderTopic '(?=.+Leader:\s*[23]\b)(?=.+Isr:\s*(?:2,3|3,2)\b)'
    Invoke-Lab @('up','-d','--wait','--wait-timeout','100','broker1')
    $caughtUp = Wait-PreferredPartition $leaderTopic '(?=.+Leader:\s*[23]\b)(?=.+Isr:\s*\d,\d,\d\b)'
    Invoke-Kafka 'leader-election' @('--election-type','preferred','--topic',$leaderTopic,'--partition','0')
    $elected = Wait-PreferredPartition $leaderTopic '(?=.+Leader:\s*1\b)(?=.+Isr:\s*\d,\d,\d\b)'
    "Initial leaders by partition: $($initialLeaders -join ', ')"
    "After failover: $failedOver"
    "After full ISR recovered: $caughtUp"
    "After preferred election: $elected"
} finally {
    Invoke-Lab @('down','--volumes')
}
