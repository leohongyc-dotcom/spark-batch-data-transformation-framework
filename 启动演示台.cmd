@echo off
rem ============================================================
rem  Spark Batch Data Transformation Framework - live demo
rem  Double-click this file. It needs no PowerShell knowledge.
rem ============================================================
setlocal
chcp 65001 >nul
cd /d "%~dp0"
set "URL=http://127.0.0.1:8777"

rem If the demo server is already up, just open the browser.
powershell -NoProfile -Command "$c=New-Object Net.Sockets.TcpClient; try{$c.Connect('127.0.0.1',8777); exit 0}catch{exit 1}" >nul 2>&1
if not errorlevel 1 (
    echo [demo] server already running, opening %URL%
    start "" "%URL%"
    exit /b 0
)

echo [demo] starting local server at %URL%
echo [demo] close this window or press Ctrl+C to stop
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0demo\live\start.ps1"
echo.
echo [demo] server stopped.
pause
