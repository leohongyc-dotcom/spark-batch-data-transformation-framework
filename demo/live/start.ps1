# 启动实时运行演示台（Windows / PowerShell）
# 用法：右键本文件 →「使用 PowerShell 运行」，或在终端执行 .\demo\live\start.ps1

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
Set-Location -LiteralPath $root

$py = Join-Path $root '.venv\Scripts\python.exe'
if (-not (Test-Path $py)) {
    Write-Host "找不到虚拟环境解释器：$py" -ForegroundColor Red
    Write-Host '请先在项目根目录执行：python -m venv .venv  &&  .\.venv\Scripts\python.exe -m pip install -e ".[dev]"' -ForegroundColor Yellow
    Read-Host '按回车退出'
    exit 1
}

# Spark on Windows 需要 winutils 在 PATH 里，worker 进程要指向同一个解释器
$env:JAVA_HOME = 'D:\java17'
$env:HADOOP_HOME = 'D:\hadoop'
$env:PATH = "D:\hadoop\bin;$env:PATH"
$env:PYSPARK_PYTHON = $py
$env:PYSPARK_DRIVER_PYTHON = $py

Write-Host ''
Write-Host '  实时运行演示台  http://127.0.0.1:8777' -ForegroundColor Cyan
Write-Host '  浏览器会自动打开，关闭本窗口或按 Ctrl+C 结束服务' -ForegroundColor DarkGray
Write-Host ''

Start-Process 'http://127.0.0.1:8777'
& $py (Join-Path $PSScriptRoot 'server.py')
