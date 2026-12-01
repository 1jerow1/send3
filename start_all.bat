@echo off

rem All clients from clients\ in this one window.
rem Only some of them: start_all.bat basterShop send2
rem Full path - so the file can be copied anywhere (e.g. to the Desktop).

cd /d "D:\oleg\pet pojects\send3"
title send3 - all clients

python run_all.py %*

pause
