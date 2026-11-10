# Shared helpers for the Windows cluster scripts. Dot-source this file; don't run it.
$ErrorActionPreference = 'Stop'
$RepoRoot = Split-Path -Parent $PSScriptRoot
$Venv = Join-Path $RepoRoot '.venv'
$Py = Join-Path $Venv 'Scripts\python.exe'

function Fail([string]$Message) {
    Write-Host "ERROR: $Message" -ForegroundColor Red
    exit 1
}

# Load KEY=value lines from .env without overriding variables already set.
function Import-DotEnv {
    $envFile = Join-Path $RepoRoot '.env'
    if (-not (Test-Path $envFile)) { Fail '.env not found. Run: Copy-Item .env.example .env  (then set MASTER_IP)' }
    foreach ($line in Get-Content $envFile) {
        $t = $line.Trim()
        if ($t -eq '' -or $t.StartsWith('#') -or -not $t.Contains('=')) { continue }
        $key, $value = $t.Split('=', 2)
        $key = $key.Trim(); $value = $value.Trim().Trim('"').Trim("'")
        if ($value -ne '' -and -not [Environment]::GetEnvironmentVariable($key)) {
            Set-Item -Path "Env:$key" -Value $value
        }
    }
}

function Find-Java {
    if ($env:JAVA_HOME -and (Test-Path (Join-Path $env:JAVA_HOME 'bin\java.exe'))) { return }
    foreach ($root in 'C:\Program Files\Eclipse Adoptium', 'C:\Program Files\Java', 'C:\Program Files\Microsoft') {
        $jdk = Get-ChildItem -Path $root -Directory -Filter 'jdk-17*' -ErrorAction SilentlyContinue |
            Sort-Object Name -Descending | Select-Object -First 1
        if ($jdk) { $env:JAVA_HOME = $jdk.FullName; return }
    }
    Fail 'Java 17 not found. Install it: winget install EclipseAdoptium.Temurin.17.JDK'
}

# IP that OTHER machines should use to reach this one (interface of the default route).
function Get-LocalIp {
    if ($env:USE_TAILSCALE -eq '1' -and (Get-Command tailscale -ErrorAction SilentlyContinue)) {
        return (tailscale ip -4 | Select-Object -First 1)
    }
    $route = Get-NetRoute -DestinationPrefix '0.0.0.0/0' | Sort-Object RouteMetric | Select-Object -First 1
    return (Get-NetIPAddress -InterfaceIndex $route.ifIndex -AddressFamily IPv4 | Select-Object -First 1).IPAddress
}

# pip-installed PySpark ships the full Spark runtime, so the venv pins the Spark version.
function Get-SparkHome {
    return (& $Py -c 'import os, pyspark; print(os.path.dirname(pyspark.__file__))')
}
