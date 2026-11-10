# One-time setup on Windows: Python 3.11 venv with the pinned dependencies.
# Usage (from the repo root):  powershell -ExecutionPolicy Bypass -File cluster\setup.ps1
. "$PSScriptRoot\_common.ps1"

if (-not (Get-Command uv -ErrorAction SilentlyContinue)) {
    Fail 'uv not found. Install: winget install astral-sh.uv   (then open a new terminal)'
}
Find-Java
Write-Host "Java:   $env:JAVA_HOME"

Set-Location $RepoRoot
if (-not (Test-Path $Py)) {
    uv venv --python 3.11 $Venv
    if ($LASTEXITCODE -ne 0) { Fail 'uv venv failed' }
}
uv pip install --python $Py -r requirements.txt
if ($LASTEXITCODE -ne 0) { Fail 'installing requirements failed' }
uv pip install --python $Py --no-deps -e .
if ($LASTEXITCODE -ne 0) { Fail 'installing the project package failed' }

if (-not (Test-Path (Join-Path $RepoRoot '.env'))) {
    Copy-Item (Join-Path $RepoRoot '.env.example') (Join-Path $RepoRoot '.env')
    Write-Host 'Created .env from .env.example. Edit MASTER_IP / WORKER_* now.' -ForegroundColor Yellow
}

& $Py -c "import platform, pyspark, numpy, pandas, pyarrow; print('Python', platform.python_version(), '| PySpark', pyspark.__version__, '| numpy', numpy.__version__, '| pandas', pandas.__version__, '| pyarrow', pyarrow.__version__)"

if (-not $env:HADOOP_HOME) {
    Write-Host 'NOTE: HADOOP_HOME is not set. Spark workers usually run without it; if a job fails with a' -ForegroundColor Yellow
    Write-Host '      "winutils.exe" error, see the Windows section of README.md.' -ForegroundColor Yellow
}
Write-Host 'Setup complete. Next: cluster\start-worker.ps1'
