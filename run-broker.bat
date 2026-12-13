@echo off
cd /d "%~dp0"
java -cp out com.messageflow.broker.BrokerServer 9101
