# Opens the dashboard of the bot running on the server: SSH tunnel + browser.
#     .\scripts\open_server_dashboard.ps1
# Close this window to close the tunnel. The bot on the server is not affected.
param([int]$Port = 8051, [switch]$NoBrowser)

$ipFile = "$HOME\.oci\trading-bot.ip"
$key = "$HOME\.ssh\oracle_bot.key"
foreach ($f in $ipFile, $key) { if (-not (Test-Path $f)) { Write-Host "Missing file: $f" -ForegroundColor Red; Read-Host "Press Enter"; exit 1 } }
$ip = (Get-Content $ipFile -Raw).Trim()
$url = "http://127.0.0.1:$Port"
$Host.UI.RawUI.WindowTitle = "Dashboard - server bot"

function Test-Dashboard { try { (Invoke-WebRequest $url -UseBasicParsing -TimeoutSec 5).StatusCode -eq 200 } catch { $false } }

if (Test-Dashboard) {  # a tunnel is already open
    if (-not $NoBrowser) { Start-Process $url }
    exit 0
}
Write-Host "Connecting to the server..."
$forward = @('-L', "127.0.0.1:${Port}:127.0.0.1:8050")
# Also answer on the address the PC dashboard used (old bookmarks), unless something still uses it.
if (-not (Get-NetTCPConnection -LocalPort 8050 -State Listen -ErrorAction SilentlyContinue)) { $forward += '-L', '127.0.0.1:8050:127.0.0.1:8050' }
$ssh = Start-Process ssh -NoNewWindow -PassThru -ArgumentList (@('-N') + $forward + @('-i', "`"$key`"",
    '-o', 'ExitOnForwardFailure=yes', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10', '-o', 'ServerAliveInterval=30', "ubuntu@$ip"))
try {
    $ok = $false
    foreach ($i in 1..20) { if ($ssh.HasExited) { break }; if (Test-Dashboard) { $ok = $true; break }; Start-Sleep 1 }
    if (-not $ok) { Write-Host "Could not open the dashboard (server unreachable or dashboard stopped)." -ForegroundColor Red; Read-Host "Press Enter"; exit 1 }
    Write-Host "Dashboard: $url" -ForegroundColor Green
    Write-Host "KEEP THIS WINDOW OPEN while you use the dashboard. Closing it does not stop the bot."
    if (-not $NoBrowser) { Start-Process $url }
    $ssh.WaitForExit()
    Write-Host "The connection was closed." -ForegroundColor Yellow
    Read-Host "Press Enter"
} finally { if (-not $ssh.HasExited) { $ssh.Kill() } }
