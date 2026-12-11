@echo off
cd /d "%~dp0"
title Sengled Lights Server
python server\sengled_server.py
pause
