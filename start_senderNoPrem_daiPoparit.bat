@echo off
setlocal
cd /d "%~dp0"
set "AUTOSENDER_CLIENT=daiPoparit"
python auto_senderNoPrem.py
pause
