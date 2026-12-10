$ErrorActionPreference = 'Stop'
$project = "kafka-controller-$([guid]::NewGuid().ToString('N').Substring(0,12))"
$compose = Join-Path $PSScriptRoot '../infra/compose.isr.yaml'
$topic = 'lab-controller-existing'
$newTopic = 'lab-controller-new'
$bootstrap = 'localhost:29092'
$adminConfig = '/tmp/lab-controller-admin.properties'

function Invoke-Lab([string[]]$Options) {
    $output = docker compose -p $project -f $compose @Options
    if ($LASTEXITCODE -ne 0) { throw "Compose command failed: $($Options[0])" }
    return $output
}

function Invoke-Kafka([string]$Tool, [string[]]$Options) {
    Invoke-Lab (@('exec','-T','broker1',"/opt/kafka/bin/kafka-$Tool.sh",'--bootstrap-server',$bootstrap) + $Options)
}

function Read-Fixture {
    $records = @(Invoke-Kafka 'console-consumer' @('--topic',$topic,'--partition','0','--offset','earliest',
        '--max-messages','1','--timeout-ms','10000'))
    if (($records -join ',') -cne 'committed-before-quorum-loss') {
        throw "Could not read the committed baseline: $records"
    }
}

try {
    Invoke-Lab @('up','-d','--wait','--wait-timeout','150')
    Invoke-Kafka 'topics' @('--create','--topic',$topic,'--replica-assignment','1:2:3','--config','min.insync.replicas=2')
    'committed-before-quorum-loss' | docker compose -p $project -f $compose exec -T broker1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server $bootstrap --topic $topic --sync --producer-property acks=all --producer-property delivery.timeout.ms=15000 --producer-property request.timeout.ms=8000
    if ($LASTEXITCODE -ne 0) { throw 'Could not publish baseline' }
    Read-Fixture

    @('default.api.timeout.ms=8000','request.timeout.ms=3000') |
        docker compose -p $project -f $compose exec -T broker1 sh -c "cat > $adminConfig"
    if ($LASTEXITCODE -ne 0) { throw 'Could not write admin timeouts' }
    $partition = Invoke-Kafka 'topics' @('--describe','--topic',$topic)
    if (($partition -join "`n") -notmatch 'Leader:\s+1\s+Replicas:\s+1,2,3\s+Isr:\s+1,2,3\b') {
        throw "Expected the existing partition to start with its preferred broker leader and full ISR: $partition"
    }
    $status = Invoke-Kafka 'metadata-quorum' @('--command-config',$adminConfig,'describe','--status')
    $leader = [regex]::Match(($status -join "`n"),'LeaderId:\s+10([123])').Groups[1].Value
    if (-not $leader) { throw "No initial controller leader: $status" }
    $other = 1..3 | Where-Object { "$_" -ne $leader } | Select-Object -First 1
    $stopped = @("controller$leader", "controller$other")
    Invoke-Lab (@('stop') + $stopped)
    $running = @(Invoke-Lab @('ps','--status','running','--services'))
    if (@($running | Where-Object { $_ -like 'controller*' }).Count -ne 1 -or
        @($running | Where-Object { $_ -like 'broker*' }).Count -ne 3) {
        throw "Expected one controller and three brokers to remain running: $running"
    }
    # Broker-side quorum status may retain the last known leader ID during an outage.
    $quorum = docker compose -p $project -f $compose exec -T broker1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server $bootstrap --command-config $adminConfig describe --status 2>&1
    $quorum | Where-Object { $_ -match 'LeaderId|HighWatermark|Timeout' }
    $blocked = docker compose -p $project -f $compose exec -T broker1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server $bootstrap --command-config $adminConfig --create --topic $newTopic --partitions 1 --replication-factor 3 2>&1
    if ($LASTEXITCODE -eq 0 -or ($blocked -join "`n") -notmatch 'TimeoutException|Timed out|NOT_CONTROLLER|ControllerNotAvailable') {
        throw "Expected the metadata write to fail while two controllers were down: $blocked"
    }
    Read-Fixture
    "Stopped $($stopped -join ', '); metadata create was rejected with all three broker containers running, and the committed record remained readable"

    Invoke-Lab (@('up','-d','--wait','--wait-timeout','120') + $stopped)
    $deadline = [datetime]::UtcNow.AddSeconds(60)
    do {
        $recovered = docker compose -p $project -f $compose exec -T broker1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server $bootstrap --command-config $adminConfig describe --status 2>&1
        if ($LASTEXITCODE -eq 0 -and ($recovered -join "`n") -match 'LeaderId:\s+10[123]') { break }
        if ([datetime]::UtcNow -ge $deadline) { throw "Controller majority did not recover: $recovered" }
        Start-Sleep -Milliseconds 500
    } while ($true)
    Invoke-Kafka 'topics' @('--create','--topic','lab-controller-recovered','--partitions','1','--replication-factor','3')
    Read-Fixture
    'Controller quorum recovered and accepted a fresh metadata write'
} finally {
    Invoke-Lab @('down','--volumes')
}
