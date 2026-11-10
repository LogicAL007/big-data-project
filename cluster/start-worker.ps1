# Start a Spark worker in the foreground and register it with the master (Ctrl+C stops it).
# Usage (from the repo root):
#   powershell -ExecutionPolicy Bypass -File cluster\start-worker.ps1 [-Cores 2] [-Memory 4g]
param([int]$Cores = 0, [string]$Memory = '')
. "$PSScriptRoot\_common.ps1"
Import-DotEnv
if (-not (Test-Path $Py)) { Fail 'Python venv missing. Run: cluster\setup.ps1' }
Find-Java

if ($Cores -le 0) { $Cores = if ($env:WORKER_CORES) { [int]$env:WORKER_CORES } else { 2 } }
if (-not $Memory) { $Memory = if ($env:WORKER_MEMORY) { $env:WORKER_MEMORY } else { '4g' } }
$Master = $env:MASTER_IP
if (-not $Master) { Fail 'Set MASTER_IP in .env' }
$MasterPort = if ($env:SPARK_MASTER_PORT) { $env:SPARK_MASTER_PORT } else { '7077' }
$WorkerPort = if ($env:WORKER_PORT) { $env:WORKER_PORT } else { '7100' }
$WorkerUi = if ($env:WORKER_WEBUI_PORT) { $env:WORKER_WEBUI_PORT } else { '8081' }
$HostIp = if ($env:WORKER_IP) { $env:WORKER_IP } else { Get-LocalIp }
if (-not $HostIp) { Fail 'Could not detect this machine''s IP. Set WORKER_IP in .env.' }

& $Py (Join-Path $RepoRoot 'cluster\check_ports.py') --host $Master --ports $MasterPort --quiet
if ($LASTEXITCODE -ne 0) { Fail "Cannot reach the master at ${Master}:$MasterPort. Is it running? Same network/Tailscale?" }

$env:SPARK_HOME = Get-SparkHome
$env:SPARK_LOCAL_IP = $HostIp
# Executors launch "python" from PATH: put this machine's venv (Python 3.11) first.
$env:PATH = "$Venv\Scripts;$env:JAVA_HOME\bin;$env:PATH"
$WorkDir = Join-Path $RepoRoot '.spark\work'
New-Item -ItemType Directory -Force -Path $WorkDir | Out-Null

Write-Host "Worker $HostIp ($Cores cores, $Memory) -> spark://${Master}:$MasterPort  | UI http://${HostIp}:$WorkerUi"
& (Join-Path $env:SPARK_HOME 'bin\spark-class.cmd') org.apache.spark.deploy.worker.Worker `
    --host $HostIp --port $WorkerPort --webui-port $WorkerUi `
    --cores $Cores --memory $Memory --work-dir $WorkDir "spark://${Master}:$MasterPort"
