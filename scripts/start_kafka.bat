@echo off
set KAFKA_OPTS=-Duser.language=en -Duser.country=US
cd /d C:\Kafka
.\bin\windows\kafka-server-start.bat .\config\server.properties
