@echo off

cd /d "D:\oleg\pet pojects\send3"

python tdataToSession\tdata_to_session.py --accounts tdataToSession\accounts --sessions sessions

python broadcast.py

pause
