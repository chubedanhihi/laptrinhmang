@echo off
chcp 65001 > nul
cd /d "%~dp0"
if not exist "out" mkdir out

echo Dang bien dich MessageFlow (ban gon)...
powershell -NoProfile -Command "$files = Get-ChildItem -Path 'src' -Filter *.java -Recurse | Resolve-Path -Relative; javac -encoding UTF-8 -d out $files"
if errorlevel 1 exit /b 1

echo Bien dich thanh cong! Cac file .class nam trong .\out
