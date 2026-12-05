@echo off
cd /d "%~dp0"
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\aquawatch.ps1" -Action download
set "RC=%ERRORLEVEL%"
echo Exit code: %RC%
pause
exit /b %RC%
