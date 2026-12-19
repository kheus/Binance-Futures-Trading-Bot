<#
.SYNOPSIS
  Start the trading bot stack on Windows: Kafka, the candle producer, the bot and the web
  dashboard (http://127.0.0.1:8050), each in its own PowerShell window. Anything already
  running is left alone (no duplicates).

.EXAMPLE
  .\scripts\start_bot.ps1                        # testnet database (trading_bot_testnet)
  .\scripts\start_bot.ps1 -DbName trading_bot    # the database from config/config.yaml
  .\scripts\start_bot.ps1 -NoBrowser             # do not open the dashboard in the browser

  Which Binance network is used (testnet or live) is decided ONLY by binance.base_url in
  config/config.yaml. To stop: Ctrl+C (or close) in each window. Open positions keep their
  protective stop on Binance while the bot is stopped.
#>
param(
    [string]$DbName = "trading_bot_testnet",
    [switch]$NoBrowser,
    [string]$KafkaHome = $(if ($env:KAFKA_HOME) { $env:KAFKA_HOME } else { Join-Path $env:USERPROFILE "kafka" })
)
$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$python = Join-Path $root ".venv\Scripts\python.exe"

function Test-PortListening([int]$port) {
    [bool](Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue)
}
function Test-PythonRunning([string]$script) {
    [bool](Get-CimInstance Win32_Process -Filter "Name='python.exe'" |
        Where-Object { $_.CommandLine -like "*$script*" })
}
function Start-Window([string]$title, [string]$command) {
    $full = "`$Host.UI.RawUI.WindowTitle = '$title'; Set-Location '$root'; $command"
    Start-Process powershell -ArgumentList "-NoExit", "-Command", $full | Out-Null
}

foreach ($f in @($python, (Join-Path $root "config\config.yaml"))) {
    if (-not (Test-Path $f)) { throw "Missing $f" }
}
$baseUrl = (Select-String -Path (Join-Path $root "config\config.yaml") -Pattern '^\s*base_url:\s*"?([^"\s]+)' |
    Select-Object -First 1).Matches.Groups[1].Value
Write-Host "Binance network : $baseUrl"
Write-Host "Database        : $DbName"

# 1) Kafka (KRaft, port 9092)
if (Test-PortListening 9092) {
    Write-Host "Kafka           : already running"
} else {
    $javaHome = $env:JAVA_HOME
    if (-not $javaHome) {
        $javaHome = (Get-ChildItem "C:\Program Files\Eclipse Adoptium" -Directory -ErrorAction SilentlyContinue |
            Sort-Object Name -Descending | Select-Object -First 1).FullName
    }
    if (-not $javaHome) { throw "Java not found: set JAVA_HOME" }
    if (-not (Test-Path (Join-Path $KafkaHome "bin\windows\kafka-server-start.bat"))) { throw "Kafka not found in $KafkaHome (set KAFKA_HOME)" }
    Start-Window "Kafka" ("`$env:JAVA_HOME = '$javaHome'; `$env:Path = '$javaHome\bin;' + `$env:Path; " +
        "`$env:KAFKA_HEAP_OPTS = '-Xmx1G -Xms1G'; Set-Location '$KafkaHome'; " +
        ".\bin\windows\kafka-server-start.bat config\server.properties")
    Write-Host -NoNewline "Kafka           : starting"
    for ($i = 0; $i -lt 60 -and -not (Test-PortListening 9092); $i++) { Start-Sleep 1; Write-Host -NoNewline "." }
    if (-not (Test-PortListening 9092)) { throw "Kafka did not start - check the Kafka window" }
    Write-Host " ok"
}

$pyEnv = "`$env:PYTHONPATH = '$root'; `$env:PYTHONUNBUFFERED = '1'; "

# 2) Candle producer (Binance websocket -> Kafka)
if (Test-PythonRunning "kafka_consumer.py") {
    Write-Host "Producer        : already running"
} else {
    Start-Window "Bot - producer" ($pyEnv + "& '$python' -u src\data_ingestion\kafka_consumer.py")
    Write-Host "Producer        : started"
}

# 3) Bot
if (Test-PythonRunning "main_bot.py") {
    Write-Host "Bot             : already running (stop it first to restart)"
} else {
    Start-Window "Bot - main" ($pyEnv + "`$env:BOT_DB_NAME = '$DbName'; & '$python' -u src\processing_core\main_bot.py")
    Write-Host "Bot             : started - logs also in logs\main_bot.log"
}

# 4) Web dashboard (read-only, local only)
if (Test-PortListening 8050) {
    Write-Host "Dashboard       : already running"
} else {
    Start-Window "Bot - dashboard" ($pyEnv + "`$env:BOT_DB_NAME = '$DbName'; & '$python' -u -m src.dashboard.app")
    for ($i = 0; $i -lt 30 -and -not (Test-PortListening 8050); $i++) { Start-Sleep 1 }
    Write-Host "Dashboard       : $(if (Test-PortListening 8050) { 'started' } else { 'not answering yet - check its window' })"
}
Write-Host "Dashboard URL   : http://127.0.0.1:8050"
if (-not $NoBrowser) { Start-Process "http://127.0.0.1:8050" }
