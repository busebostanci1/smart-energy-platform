@echo off
rem Bu penceyi psql icin hazirlar (sadece bu pencerede gecerli).
set "PATH=%PATH%;C:\Program Files\PostgreSQL\18\bin"
set PGPASSWORD=smartenergy
echo psql hazir: PATH ve PGPASSWORD bu pencere icin ayarlandi.