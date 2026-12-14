# ==============================================================================
# 1-Click Windows Master + 2 Ubuntu Workers Launcher (PowerShell)
# Starts:
#   1. Windows Tailscale <-> WSL2 TCP Bridge + WSL2 Keepalive
#   2. WSL2 HDFS NameNode (:9000, :9870) + Spark Master (:7077, :8080)
#   3. Remote Ubuntu Workers via SSH Key: worker-trang (100.108.154.119) & worker-hai (100.101.213.97)
# ==============================================================================
$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)

$TailscaleIp = (& "C:\Program Files\Tailscale\tailscale.exe" ip -4 | Select-Object -First 1).Trim()
Write-Host ">>> Windows Master Tailscale IP: $TailscaleIp" -ForegroundColor Cyan

# Start Windows Tailscale <-> WSL2 TCP Bridge in background if not already listening on :7077
$Listening = Get-NetTCPConnection -LocalAddress $TailscaleIp -LocalPort 7077 -State Listen -ErrorAction SilentlyContinue
if (-not $Listening) {
    Write-Host ">>> Starting Windows <-> WSL2 Tailscale TCP Bridge..." -ForegroundColor Green
    Start-Process -WindowStyle Hidden python -ArgumentList "`"$RepoRoot\infra\ubuntu\wsl_tailscale_bridge.py`"", "--bind-ip", $TailscaleIp
    Start-Sleep -Seconds 2
}

# Attach Tailscale IP to WSL2 loopback and start all 3-machine daemons
wsl -d Ubuntu -u root -- bash -lc "ip -4 addr show lo | grep -qF '$TailscaleIp' || ip addr add '$TailscaleIp/32' dev lo"
wsl -d Ubuntu -- bash -lc @"
set -e
WSL_IP=`$(ip -4 -o addr show eth0 | awk '{print `$4}' | cut -d/ -f1 | head -n1)
pkill -f '[s]ocat TCP-LISTEN:7077' 2>/dev/null || true
pkill -f '[s]ocat TCP-LISTEN:8080' 2>/dev/null || true
nohup socat "TCP-LISTEN:7077,bind=`${WSL_IP},fork,reuseaddr" "TCP:${TailscaleIp}:7077" >/tmp/socat_7077_eth0.log 2>&1 &
nohup socat "TCP-LISTEN:7077,bind=127.0.0.1,fork,reuseaddr" "TCP:${TailscaleIp}:7077" >/tmp/socat_7077_lo.log 2>&1 &
nohup socat "TCP-LISTEN:8080,bind=`${WSL_IP},fork,reuseaddr" "TCP:${TailscaleIp}:8080" >/tmp/socat_8080_eth0.log 2>&1 &
nohup socat "TCP-LISTEN:8080,bind=127.0.0.1,fork,reuseaddr" "TCP:${TailscaleIp}:8080" >/tmp/socat_8080_lo.log 2>&1 &
cd /opt/DS_Hadoop_Spark_TFIDF
./infra/ubuntu/cluster_ctl.sh start
"@

Write-Host ""
Write-Host "======================================================================" -ForegroundColor Green
Write-Host " CLUSTER IS LIVE! Open in Windows Browser:" -ForegroundColor Green
Write-Host "  - HDFS NameNode UI (2 DataNodes) : http://localhost:9870"
Write-Host "  - Spark Master UI  (2 Workers)   : http://localhost:8080"
Write-Host "  - Wiki TF-IDF Search Web UI      : http://127.0.0.1:8765"
Write-Host "======================================================================" -ForegroundColor Green
