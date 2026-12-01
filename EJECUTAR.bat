@echo off
rem Ejecuta todo con doble clic en Windows: instala, genera los datos (si no existen) y lanza el prototipo
cd /d "%~dp0"
set PY=py
where py >nul 2>nul || set PY=python
set NUEVO=0
if not exist datos set NUEVO=1
if %NUEVO%==1 %PY% -m pip install -q -r requirements.txt
if %NUEVO%==1 %PY% generar_datos.py
if %NUEVO%==1 %PY% sql\generar_carga_neon.py
if %NUEVO%==1 %PY% mongo\generar_mongo.py
%PY% -u prototipo.py
pause
