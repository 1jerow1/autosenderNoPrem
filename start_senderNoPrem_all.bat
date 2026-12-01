@echo off
setlocal
cd /d "%~dp0"
python launch_all_clients.py
set "LAUNCH_EXIT_CODE=%ERRORLEVEL%"
pause
exit /b %LAUNCH_EXIT_CODE%
