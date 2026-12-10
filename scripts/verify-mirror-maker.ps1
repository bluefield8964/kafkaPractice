$ErrorActionPreference = 'Stop'
$project = "kafka-mirror-$([guid]::NewGuid().ToString('N').Substring(0,12))"
$file = Join-Path $PSScriptRoot '../infra/compose.mirror.yaml'
$compose = @('compose','-p',$project,'-f',$file)
$topic = 'lab-mirror-orders'
$remote = "source.$topic"
$group = 'lab-mirror-consumer'

function Invoke-Lab([string[]]$Options) {
    $result = docker @compose @Options
    if ($LASTEXITCODE -ne 0) { throw "Mirror Compose command failed: $($Options[0])" }
    return $result
}

function Publish([string[]]$Records, [string]$Cluster = 'source', [string]$TopicName = $topic) {
    $output = $Records | docker @compose exec -T $Cluster /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server "${Cluster}:29092" --topic $TopicName --sync --producer-property acks=all 2>&1
    if ($LASTEXITCODE -ne 0 -or ($output -join ' ') -match 'ERROR|Exception') { throw "Publication to $Cluster failed: $output" }
}

function Read-Snapshot([string]$Cluster, [string]$TopicName) {
    $offset = Invoke-Lab @('exec','-T',$Cluster,'/opt/kafka/bin/kafka-get-offsets.sh',
        '--bootstrap-server',"${Cluster}:29092",'--topic',$TopicName,'--time','latest')
    $count = [int](($offset -split ':')[-1])
    $records = @(Invoke-Lab @('exec','-T',$Cluster,'/opt/kafka/bin/kafka-console-consumer.sh',
        '--bootstrap-server',"${Cluster}:29092",'--topic',$TopicName,'--partition','0','--offset','earliest',
        '--max-messages',"$count",'--timeout-ms','10000'))
    if ($records.Count -ne $count -or @($records | Sort-Object -CaseSensitive -Unique).Count -ne $count) {
        throw "Incomplete snapshot or duplicate event IDs on $Cluster"
    }
    return $records
}

function Repair-MissingEvents {
    $sourceEvents = @(Read-Snapshot 'source' $topic)
    $targetEvents = @(Read-Snapshot 'target' $remote)
    $missingOnSource = @($targetEvents | Where-Object { $sourceEvents -cnotcontains $_ })
    $missingOnTarget = @($sourceEvents | Where-Object { $targetEvents -cnotcontains $_ })
    if ($missingOnSource.Count) { Publish $missingOnSource 'source' $topic }
    if ($missingOnTarget.Count) { Publish $missingOnTarget 'target' $remote }
    return $missingOnSource.Count + $missingOnTarget.Count
}

function Wait-MirrorCount([long]$Expected) {
    $deadline = [datetime]::UtcNow.AddSeconds(60)
    do {
        $offsets = docker @compose exec -T target /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server target:29092 --topic $remote --time latest 2>$null
        if ($LASTEXITCODE -eq 0 -and $offsets -contains "${remote}:0:$Expected") { return }
        if ([datetime]::UtcNow -ge $deadline) { throw "Mirror did not reach $Expected records: $offsets" }
        Start-Sleep -Milliseconds 700
    } while ($true)
}

try {
    Invoke-Lab @('up','-d','--wait','--wait-timeout','100','source','target')
    $ids = foreach ($cluster in 'source','target') {
        $quorum = Invoke-Lab @('exec','-T',$cluster,'/opt/kafka/bin/kafka-metadata-quorum.sh',
            '--bootstrap-server',"${cluster}:29092",'describe','--status')
        ($quorum | Where-Object { $_ -match '^ClusterId:' }) -replace '^ClusterId:\s*',''
    }
    if (@($ids).Count -ne 2 -or $ids[0] -eq $ids[1]) { throw "Expected distinct Kafka cluster IDs: $ids" }
    Invoke-Lab @('exec','-T','source','/opt/kafka/bin/kafka-topics.sh','--bootstrap-server','source:29092',
        '--topic',$topic,'--create','--partitions','1','--replication-factor','1')
    Publish @('created','paid')
    Invoke-Lab @('up','-d','mirror')
    Wait-MirrorCount 2
    $sourceRead = @(Invoke-Lab @('exec','-T','source','/opt/kafka/bin/kafka-console-consumer.sh',
        '--bootstrap-server','source:29092','--topic',$topic,'--group',$group,'--from-beginning',
        '--consumer-property','enable.auto.commit=true','--consumer-property','auto.commit.interval.ms=100',
        '--max-messages','2','--timeout-ms','10000'))
    if (($sourceRead -join ',') -cne 'created,paid') { throw "Unexpected source group records: $sourceRead" }
    Publish @('packed')
    Wait-MirrorCount 3
    $deadline = [datetime]::UtcNow.AddSeconds(60)
    $pattern = '^\s*' + [regex]::Escape($group) + '\s+' + [regex]::Escape($remote) + '\s+0\s+2\s'
    do {
        $groupState = docker @compose exec -T target /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server target:29092 --describe --group $group 2>$null
        if ($LASTEXITCODE -eq 0 -and ($groupState -match $pattern)) { break }
        if ([datetime]::UtcNow -ge $deadline) { throw "Target group offset did not reach 2: $groupState" }
        Start-Sleep -Milliseconds 700
    } while ($true)
    Invoke-Lab @('stop','mirror')
    Publish @('shipped')
    Wait-MirrorCount 3
    $timer = [Diagnostics.Stopwatch]::StartNew()
    Invoke-Lab @('up','-d','mirror')
    Wait-MirrorCount 4
    $timer.Stop()
    $result = @(Invoke-Lab @('exec','-T','target','/opt/kafka/bin/kafka-console-consumer.sh',
        '--bootstrap-server','target:29092','--topic',$remote,'--partition','0','--offset','earliest',
        '--max-messages','4','--timeout-ms','10000'))
    if (($result -join ',') -cne 'created,paid,packed,shipped') { throw "Unexpected target records: $result" }
    Invoke-Lab @('stop','mirror')
    Publish @('in-transit')
    $sourceEnd = @(Invoke-Lab @('exec','-T','source','/opt/kafka/bin/kafka-get-offsets.sh',
        '--bootstrap-server','source:29092','--topic',$topic,'--time','latest'))
    if ($sourceEnd -notcontains "${topic}:0:5") { throw "Expected five acknowledged source records: $sourceEnd" }
    Wait-MirrorCount 4
    $failover = [Diagnostics.Stopwatch]::StartNew()
    Invoke-Lab @('kill','-s','SIGKILL','source')
    $sourceState = @(Invoke-Lab @('ps','-a','--status','exited','--services','source'))
    if ($sourceState -notcontains 'source') { throw 'Source broker is still online' }
    $cutover = @(Invoke-Lab @('exec','-T','target','/opt/kafka/bin/kafka-console-consumer.sh',
        '--bootstrap-server','target:29092','--topic',$remote,'--group',$group,
        '--consumer-property','auto.offset.reset=none','--consumer-property','enable.auto.commit=true',
        '--consumer-property','auto.commit.interval.ms=100','--max-messages','2','--timeout-ms','10000'))
    if (($cutover -join ',') -cne 'packed,shipped') { throw "Unexpected target group records after cutover: $cutover" }
    'Target group resumed at translated offset 2 and consumed only packed,shipped'
    Publish @('created-on-target') 'target' $remote
    $new = @(Invoke-Lab @('exec','-T','target','/opt/kafka/bin/kafka-console-consumer.sh',
        '--bootstrap-server','target:29092','--topic',$remote,'--partition','0','--offset','4',
        '--max-messages','1','--timeout-ms','10000'))
    if (($new -join ',') -cne 'created-on-target') { throw "Unverified target write: $new" }
    $failover.Stop()
    "Source outage: one acknowledged record missing at promotion; target read/write verified after $($failover.ElapsedMilliseconds) ms"
    Invoke-Lab @('up','-d','--wait','--wait-timeout','100','source')
    $targetGroup = @(Invoke-Lab @('exec','-T','target','/opt/kafka/bin/kafka-consumer-groups.sh',
        '--bootstrap-server','target:29092','--describe','--group',$group))
    if (-not ($targetGroup -match ($pattern.Replace('0\s+2\s','0\s+4\s')))) {
        throw "Target group did not commit the processed prefix: $targetGroup"
    }
    if ((Repair-MissingEvents) -ne 2) { throw 'Expected one missing event per cluster' }
    if ((Repair-MissingEvents) -ne 0) { throw 'Reconciliation retry appended an event' }
    $restored = @(Read-Snapshot 'source' $topic)
    $promoted = @(Read-Snapshot 'target' $remote)
    if (($restored -join ',') -cne 'created,paid,packed,shipped,in-transit,created-on-target' -or
        ($promoted -join ',') -cne 'created,paid,packed,shipped,created-on-target,in-transit') {
        throw "Unexpected reconciled histories: source=$restored; target=$promoted"
    }
    # Both histories share the verified four-event prefix. Their tails have different offsets.
    Invoke-Lab @('exec','-T','source','/opt/kafka/bin/kafka-consumer-groups.sh',
        '--bootstrap-server','source:29092','--group',$group,'--topic',"${topic}:0",
        '--reset-offsets','--to-offset','4','--execute')
    Publish @('created-after-failback')
    $resumed = @(Invoke-Lab @('exec','-T','source','/opt/kafka/bin/kafka-console-consumer.sh',
        '--bootstrap-server','source:29092','--topic',$topic,'--group',$group,
        '--consumer-property','auto.offset.reset=none','--max-messages','3','--timeout-ms','10000'))
    if (($resumed -join ',') -cne 'in-transit,created-on-target,created-after-failback') {
        throw "Unexpected source group records after failback: $resumed"
    }
    'Reconciled two missing IDs, retry added zero, and restored source resumed after the shared processed prefix'
    "Replicated four ordered records across $($ids -join ' and '); restarted mirror caught up in $($timer.ElapsedMilliseconds) ms"
} catch {
    docker @compose logs --tail 45 mirror
    throw
} finally {
    Invoke-Lab @('down','--volumes')
}
