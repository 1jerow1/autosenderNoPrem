@echo off
setlocal
cd /d "%~dp0"
set "AUTOSENDER_CLIENT=%~1"
python auto_senderNoPrem.py
pause
