param(
    [switch]$ConfirmLab,
    [switch]$Benchmark,
    [ValidateRange(100,10000)][int]$Rate = 1000,
    [ValidateRange(3,30)][int]$SampleSeconds = 8
)
$ErrorActionPreference = 'Stop'
if (-not $ConfirmLab) { throw 'Supply -ConfirmLab to stop two brokers in the isolated ISR lab' }
$compose = Join-Path $PSScriptRoot '../infra/compose.isr.yaml'
$topic = "lab.isr.$([guid]::NewGuid())"
$benchmarkTopic = "$topic.perf"

function Get-PartitionState([string]$Broker, [int]$IsrSize, [int]$Excluded = 0) {
    $deadline = [DateTime]::UtcNow.AddSeconds(40)
    do {
        $description = docker compose -f $compose exec -T $Broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --describe --topic $topic
        if ($LASTEXITCODE -eq 0) {
            $row = [regex]::Match(($description -join "`n"), 'Partition:\s+0\s+Leader:\s+([123])\s+Replicas:\s+[123,]+\s+Isr:\s+([123,]+)')
            if ($row.Success -and [int]$row.Groups[1].Value -ne $Excluded -and ($row.Groups[2].Value -split ',').Count -eq $IsrSize) {
                return [int]$row.Groups[1].Value
            }
        }
        if ([DateTime]::UtcNow -ge $deadline) { throw "Expected ISR size $IsrSize, got $description" }
        Start-Sleep -Milliseconds 750
    } while ($true)
}

function Publish([string]$Broker, [string]$Value, [bool]$MustSucceed) {
    $result = $Value | docker compose -f $compose exec -T $Broker /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:29092 --topic $topic --sync --producer-property acks=all --producer-property enable.idempotence=false --producer-property retries=0 --producer-property max.block.ms=10000 --producer-property request.timeout.ms=5000 --producer-property delivery.timeout.ms=10000 2>&1
    $code = $LASTEXITCODE
    $detail = $result | Out-String
    if ($MustSucceed) {
        if ($code -ne 0 -or $detail -match 'Exception|ERROR') { throw "Write was rejected: $detail" }
    } elseif ($detail -notmatch 'NotEnoughReplicasException|NotEnoughReplicasAfterAppendException') {
        throw "Expected minISR rejection, got exit $code with $detail"
    }
}

function Measure-Producer([string]$Phase, [string]$Broker) {
    $records = $Rate * $SampleSeconds
    $budget = $SampleSeconds + 30
    $job = Start-Job -ArgumentList $compose,$Broker,$benchmarkTopic,$records,$Rate,$budget -ScriptBlock {
        param($Compose,$Broker,$Topic,$Records,$Rate,$Budget)
        $result = docker compose -f $Compose exec -T $Broker timeout $Budget /opt/kafka/bin/kafka-producer-perf-test.sh --topic $Topic --num-records $Records --record-size 512 --throughput $Rate --producer-props bootstrap.servers=localhost:29092 acks=all enable.idempotence=true batch.size=65536 linger.ms=10 compression.type=lz4 request.timeout.ms=5000 delivery.timeout.ms=15000 2>&1
        [pscustomobject]@{ Code = $LASTEXITCODE; Lines = @($result | ForEach-Object { "$_" }) }
    }
    try {
        Start-Sleep -Seconds 3
        $containers = @(docker compose -f $compose ps --status running --quiet broker1 broker2 broker3)
        if ($LASTEXITCODE -ne 0 -or -not $containers.Count) { throw 'Could not identify live broker containers' }
        $usage = @(docker stats --no-stream --format '{{.Name}} cpu={{.CPUPerc}} memory={{.MemUsage}} net={{.NetIO}} block={{.BlockIO}}' @containers)
        if ($LASTEXITCODE -ne 0 -or $usage.Count -ne $containers.Count) { throw 'Could not record broker resource snapshot' }
        if (-not (Wait-Job $job -Timeout ($budget + 15))) { throw "Benchmark phase $Phase did not finish" }
        $result = Receive-Job $job
        $summary = $result.Lines | Where-Object { $_ -match "^$records records sent,.*99th" } | Select-Object -Last 1
        if ($result.Code -ne 0 -or -not $summary -or ($result.Lines -join "`n") -match 'Exception|ERROR') {
            throw "Benchmark phase $Phase did not acknowledge all records: $($result.Lines)"
        }
        "$Phase | offered=$Rate/s | $summary"
        $usage
    } finally {
        Remove-Job $job -Force
    }
}

docker compose -f $compose up -d --wait --wait-timeout 150
if ($LASTEXITCODE -ne 0) { throw 'ISR cluster failed to start' }
docker compose -f $compose exec -T broker1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --create --topic $topic --replica-assignment 1:2:3 --config min.insync.replicas=2 --config retention.ms=3600000
if ($LASTEXITCODE -ne 0) { throw 'ISR fixture creation failed' }
$leader = Get-PartitionState broker1 3
Publish "broker$leader" 'baseline' $true
if ($Benchmark) {
    docker compose -f $compose exec -T broker1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --create --topic $benchmarkTopic --replica-assignment 1:2:3 --config min.insync.replicas=2
    if ($LASTEXITCODE -ne 0) { throw 'Benchmark topic creation failed' }
    Measure-Producer 'healthy' "broker$leader"
}
$observer = (1..3 | Where-Object { $_ -ne $leader } | Select-Object -First 1)
$stopped = [System.Collections.Generic.List[string]]::new()
try {
    $stopped.Add("broker$leader")
    docker compose -f $compose stop "broker$leader"
    if ($LASTEXITCODE -ne 0) { throw 'Could not stop the original leader' }
    $survivor = Get-PartitionState "broker$observer" 2 $leader
    Publish "broker$survivor" 'one-down' $true
    if ($Benchmark) { Measure-Producer 'one-broker-down' "broker$survivor" }
    $follower = (1..3 | Where-Object { $_ -ne $leader -and $_ -ne $survivor })
    $stopped.Add("broker$follower")
    docker compose -f $compose stop "broker$follower"
    if ($LASTEXITCODE -ne 0) { throw 'Could not stop the second broker' }
    $null = Get-PartitionState "broker$survivor" 1 $leader

    $quorum = docker compose -f $compose exec -T "broker$survivor" /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:29092 describe --status
    if ($LASTEXITCODE -ne 0 -or ($quorum -join "`n") -notmatch 'LeaderId:\s+10[123]') { throw 'Controller quorum is not healthy' }
    $rejection = [Diagnostics.Stopwatch]::StartNew()
    Publish "broker$survivor" 'must-be-rejected' $false
    $rejection.Stop()
    if ($Benchmark) { "two-brokers-down | canary attempts=1 acknowledged=0 rejected=1 elapsedMs=$($rejection.ElapsedMilliseconds)" }
    $existing = docker compose -f $compose exec -T "broker$survivor" /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:29092 --topic $topic --partition 0 --offset earliest --max-messages 2 --timeout-ms 10000
    if ($LASTEXITCODE -ne 0 -or ($existing -join ',') -cne 'baseline,one-down') { throw 'Previously committed records were not readable' }
    'Three controllers stayed available; ISR=1 rejected acks=all while prior data remained readable'
} finally {
    if ($stopped.Count) {
        $recovery = [Diagnostics.Stopwatch]::StartNew()
        docker compose -f $compose up -d --wait --wait-timeout 120 @stopped
        if ($LASTEXITCODE -ne 0) { throw 'ISR brokers did not recover' }
    }
}
$null = Get-PartitionState "broker$survivor" 3
Publish "broker$survivor" 'restored' $true
if ($Benchmark) {
    $recovery.Stop()
    "recovery | restart-to-full-ISR-and-ack-ms=$($recovery.ElapsedMilliseconds)"
    Measure-Producer 'recovered' "broker$survivor"
    $offsets = docker compose -f $compose exec -T "broker$survivor" /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:29092 --topic $benchmarkTopic --time latest
    if ($LASTEXITCODE -ne 0 -or $offsets -notcontains "${benchmarkTopic}:0:$($Rate * $SampleSeconds * 3)") {
        throw "Benchmark log end did not match the three acknowledged samples: $offsets"
    }
    "Benchmark log end verified: $offsets"
}
$all = docker compose -f $compose exec -T "broker$survivor" /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:29092 --topic $topic --partition 0 --offset earliest --max-messages 3 --timeout-ms 10000
if ($LASTEXITCODE -ne 0 -or ($all -join ',') -cne 'baseline,one-down,restored') { throw 'Unexpected records after ISR recovery' }
'ISR=3 restored acks=all writes and the rejected record was absent'
