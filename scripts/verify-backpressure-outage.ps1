$ErrorActionPreference = 'Stop'
$project = "backpressure-outage-$([guid]::NewGuid().ToString('N').Substring(0,12))"
$root = Join-Path $PSScriptRoot '..'
$compose = @('compose','-p',$project,'-f',(Join-Path $root 'infra/compose.yaml'))
$overrides = @{
    KAFKA_PORT = '19102'
    MYSQL_PORT = '13316'
    LAB_BOOTSTRAP_SERVERS = '127.0.0.1:19102'
    LAB_JDBC_URL = 'jdbc:mysql://127.0.0.1:13316/shop?allowPublicKeyRetrieval=true&sslMode=DISABLED&connectTimeout=1200&socketTimeout=4000'
    LAB_MYSQL_APP_PASSWORD = 'commerce-lab'
}
$saved = @{}
foreach ($name in $overrides.Keys) {
    $saved[$name] = [Environment]::GetEnvironmentVariable($name)
    [Environment]::SetEnvironmentVariable($name, $overrides[$name])
}
function Invoke-Lab([string[]]$Options) {
    docker @compose @Options
    if ($LASTEXITCODE -ne 0) { throw "Outage Compose command failed: $($Options[0])" }
}
Push-Location $root
try {
    Invoke-Lab @('up','-d','--wait','--wait-timeout','100','kafka','mysql')
    Get-Content -Raw infra/mysql/07-backpressure.sql |
        docker @compose exec -T -e MYSQL_PWD=commerce-lab mysql mysql -ucommerce shop
    if ($LASTEXITCODE -ne 0) { throw 'Could not initialize the MySQL ledger' }
    Invoke-Lab @('stop','mysql')
    if ((Invoke-Lab @('ps','-a','--services','--status','exited','mysql')) -notcontains 'mysql') {
        throw 'The isolated MySQL service did not stop'
    }

    $restarted = $false
    mvn -q -pl producer-consumer-labs compile exec:java '-Dexec.args=backpressure-outage' |
        ForEach-Object {
            $_
            if ($_ -match '^MySQL outage observed:' -and -not $restarted) {
                Invoke-Lab @('up','-d','--wait','--wait-timeout','55','mysql')
                $restarted = $true
            }
        }
    if ($LASTEXITCODE -ne 0 -or -not $restarted) { throw 'MySQL outage and recovery verification failed' }
} finally {
    try {
        Invoke-Lab @('down','--volumes')
    } finally {
        Pop-Location
        foreach ($name in $saved.Keys) {
            [Environment]::SetEnvironmentVariable($name, $saved[$name])
        }
    }
}
