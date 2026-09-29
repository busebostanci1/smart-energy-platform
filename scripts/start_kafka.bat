@echo off
attrib -R /S C:\Kafka\data\kraft-combined-logs\*
set KAFKA_OPTS=-Duser.language=en -Duser.country=US
cd /d C:\Kafka
.\bin\windows\kafka-server-start.bat C:\Users\buseb\projects\smart-energy-platform\scripts\kafka-server-windows.properties
