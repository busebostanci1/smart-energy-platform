@echo off
rem Bu pencereyi psql icin hazirlar (sadece bu pencerede gecerli).
rem Sifre burada YOK: PGPASSWORD kalici ortam degiskeninden (setx) gelir.
set "PATH=%PATH%;C:\Program Files\PostgreSQL\18\bin"
if defined PGPASSWORD (
    echo psql hazir: PATH ayarlandi, PGPASSWORD tanimli.
) else (
    echo UYARI: PGPASSWORD tanimli degil. Once setx ile tanimlayin, sonra yeni CMD acin.
)