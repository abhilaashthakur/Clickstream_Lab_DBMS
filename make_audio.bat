@echo off
cd /d "%~dp0"
echo Creating the narration audio with the Windows built-in voice...
echo.
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0make_audio.ps1"
echo.
echo You can close this window.
pause
