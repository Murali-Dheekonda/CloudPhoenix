@echo off
cd /d "%~dp0"
title CloudPhoenix
".venv\Scripts\python.exe" scripts\start_cloudphoenix.py
pause
