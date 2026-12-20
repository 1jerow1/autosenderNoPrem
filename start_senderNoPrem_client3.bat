@echo off
setlocal
cd /d "%~dp0"
set "AUTOSENDER_CLIENT=client3"
python auto_senderNoPrem.py
pause
