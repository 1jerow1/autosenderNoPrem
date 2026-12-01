@echo off
setlocal
cd /d "%~dp0"
set "AUTOSENDER_CLIENT=client2"
python auto_senderNoPrem.py
pause
