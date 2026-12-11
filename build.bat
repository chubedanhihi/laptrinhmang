@echo off
chcp 65001 > nul
setlocal
if not exist "out" mkdir out

echo Compiling all MessageFlow modules...
powershell -NoProfile -Command "$files = Get-ChildItem -Path 'messageflow-common\src\main\java','messageflow-broker\src\main\java','messageflow-client\src\main\java','messageflow-client\src\test\java' -Filter *.java -Recurse | Resolve-Path -Relative; javac -encoding UTF-8 -d out $files"
if errorlevel 1 exit /b 1

echo Build succeeded! Classes are in .\out
