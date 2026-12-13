@echo off
cd /d "%~dp0"

if not exist "out\com\messageflow\broker\BrokerServer.class" (
    call build.bat
    if errorlevel 1 exit /b 1
)

echo Dang mo 1 Broker + 2 Consumer + 1 Producer...
start "MessageFlow Broker (9101)" java -cp out com.messageflow.broker.BrokerServer 9101
timeout /t 2 /nobreak > nul

start "MessageFlow Consumer 1" java -cp out com.messageflow.client.ConsumerUI
start "MessageFlow Consumer 2" java -cp out com.messageflow.client.ConsumerUI
start "MessageFlow Producer" java -cp out com.messageflow.client.ProducerUI

echo Da mo xong 4 cua so demo!
