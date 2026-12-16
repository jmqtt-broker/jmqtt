$ErrorActionPreference = "Stop"

$rootDir = Split-Path -Parent $MyInvocation.MyCommand.Path

$addOpens = @(
    "--add-opens=java.base/java.lang=ALL-UNNAMED"
    "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED"
    "--add-opens=java.base/java.nio=ALL-UNNAMED"
    "--add-opens=java.base/java.io=ALL-UNNAMED"
    "--add-opens=java.base/java.util=ALL-UNNAMED"
    "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED"
    "--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED"
    "--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED"
    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED"
    "--add-opens=java.base/sun.reflect.generics.reflectiveObjects=ALL-UNNAMED"
    "--add-opens=java.base/com.sun.crypto.provider=ALL-UNNAMED"
    "--add-opens=java.management/sun.management=ALL-UNNAMED"
    "--add-opens=java.management/com.sun.jmx.mbeanserver=ALL-UNNAMED"
    "--add-opens=jdk.management/com.sun.management.internal=ALL-UNNAMED"
    "--add-opens=jdk.internal.jvmstat/sun.jvmstat.monitor=ALL-UNNAMED"
)

$heapSize = "-Xms512m -Xmx512m -XX:MaxDirectMemorySize=8g"

$springBootJar = Get-ChildItem -Path (Join-Path $rootDir "jmqtt-springboot-server\target") -Filter "*.jar" -ErrorAction SilentlyContinue | Where-Object { $_.Name -notlike "*original*" -and $_.Length -gt 1MB } | Select-Object -First 1

if ($springBootJar) {
    Write-Host "Starting JMQTT Spring Boot: $($springBootJar.Name)" -ForegroundColor Cyan
    java $heapSize $addOpens -jar $springBootJar.FullName
} else {
    $coreDir = Join-Path $rootDir "jmqtt-core"
    if (-not (Test-Path (Join-Path $coreDir "target\classes"))) {
        Write-Host "Building project first..." -ForegroundColor Yellow
        Set-Location $rootDir
        mvn clean package -DskipTests -q
        Set-Location $coreDir
        mvn dependency:copy-dependencies -DoutputDirectory=target\dependency -q
    }

    $depJars = Get-ChildItem -Path (Join-Path $coreDir "target\dependency") -Filter "*.jar" | ForEach-Object { $_.FullName }
    $cp = "target\classes;" + ($depJars -join ";")

    Write-Host "Starting JMQTT Core (main class)..." -ForegroundColor Cyan
    java $heapSize $addOpens -cp $cp com.jmqtt.core.JmqttBroker
}
