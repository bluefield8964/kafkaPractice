param([switch]$Standby, [switch]$Restart, [switch]$Scale)
$ErrorActionPreference = 'Stop'
if (@($Standby, $Restart, $Scale).Where({ $_ }).Count -gt 1) { throw 'Choose one recovery mode' }
Push-Location (Join-Path $PSScriptRoot '..')
try {
    if ($env:KAFKA_PORT -and -not $env:LAB_BOOTSTRAP_SERVERS) {
        $env:LAB_BOOTSTRAP_SERVERS = "localhost:$($env:KAFKA_PORT)"
    }
    $options = @('-Dexec.mainClass=lab.commerce.streams.StreamsRestoreLab')
    if ($Standby) { $options += '-Dexec.args=standby' }
    if ($Restart) { $options += '-Dexec.args=restart' }
    if ($Scale) { $options += '-Dexec.args=scale' }
    mvn -q -pl streams-analytics compile exec:java @options
    if ($LASTEXITCODE -ne 0) { throw 'Streams restore verification failed' }
} finally {
    Pop-Location
}
