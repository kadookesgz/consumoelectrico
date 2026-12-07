@echo off
chcp 65001 >nul
title Diagnóstico Schneider PM710
cd /d "%~dp0"
echo Diagnóstico de la lectura del Schneider PM710 (solo lectura, no cambia nada en el contador)
echo.
py diagnostico_pm710.py %*
echo.
echo Si no se soluciona, copia todo este texto y envíalo para revisarlo.
pause
