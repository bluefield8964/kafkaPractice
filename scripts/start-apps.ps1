$ErrorActionPreference = 'Stop'
Push-Location (Join-Path $PSScriptRoot '..')
try {
    mvn -B -ntp -pl order-service -am package
    if ($LASTEXITCODE -ne 0) { throw 'Maven build failed' }
    if ($env:MYSQL_PORT -and -not $env:LAB_JDBC_URL) {
        $env:LAB_JDBC_URL = "jdbc:mysql://127.0.0.1:$($env:MYSQL_PORT)/shop?allowPublicKeyRetrieval=true&sslMode=DISABLED"
    }
    if ($env:KAFKA_PORT -and -not $env:LAB_BOOTSTRAP_SERVERS) {
        $env:LAB_BOOTSTRAP_SERVERS = "localhost:$($env:KAFKA_PORT)"
    }
    # Java holds the running JAR open on Windows, so run a copy outside Maven's output directory.
    $runtimeJar = Join-Path ([IO.Path]::GetTempPath()) "kafka-commerce-order-$([guid]::NewGuid()).jar"
    Copy-Item -LiteralPath 'order-service/target/order-service-1.0.0-SNAPSHOT.jar' -Destination $runtimeJar
    try {
        java -jar $runtimeJar
        if ($LASTEXITCODE -ne 0) { throw 'Order service failed' }
    } finally {
        Remove-Item -LiteralPath $runtimeJar -ErrorAction SilentlyContinue
    }
} finally {
    Pop-Location
}
