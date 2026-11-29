@echo off
setlocal EnableExtensions DisableDelayedExpansion
set "WSL=%SystemRoot%\System32\wsl.exe"
set "DISTRO=Ubuntu"
set "LINUX_USER=muhammed_ml"
set "LINUX_HOME=/home/muhammed_ml"
set RUN="%WSL%" -d %DISTRO% -u %LINUX_USER% --cd %LINUX_HOME% --exec /bin/bash -c
set "ENVFILE=/home/muhammed_ml/nyc-taxi-verification/airflow-official.env"
set "BOOT=source %ENVFILE% && cd /home/muhammed_ml/Projects/NYC-Taxi-Big-Data-Pipeline && export PATH=$PWD/.venv-airflow/bin:$JAVA_HOME/bin:$PATH && hash -r"
set "HBOOT=cd /home/muhammed_ml/Projects/NYC-Taxi-Big-Data-Pipeline && export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 && export SPARK_LOCAL_IP=127.0.0.1 && export SPARK_HOME=$($PWD/.venv/bin/python -c 'import pyspark; from pathlib import Path; print(Path(pyspark.__file__).parent)') && test -x $SPARK_HOME/bin/spark-class && test -d $PWD/outputs/spark-events && export SPARK_HISTORY_OPTS=-Djava.net.preferIPv4Stack=true\ -Dspark.history.fs.logDirectory=file:$PWD/outputs/spark-events\ -Dspark.history.ui.port=18080\ -Dspark.history.fs.cleaner.enabled=false"
if /i "%~1"=="webserver" goto webserver
if /i "%~1"=="scheduler" goto scheduler
if /i "%~1"=="history" goto history

echo === NYC Taxi Dashboard Launcher V6 ===
echo [1/10] WSL distribution and Linux user
"%WSL%" --list --verbose
set "STAGE=WSL startup and user identity"
%RUN% "id -un; pwd; test $(id -un) = muhammed_ml"
if errorlevel 1 goto failed

echo [2/10] Project and saved Airflow configuration
set "STAGE=Project paths and environment file"
%RUN% "set -e; test -r %ENVFILE% || { echo ERROR: Airflow environment file missing; exit 2; }; %BOOT%; echo Project: $PWD; echo AIRFLOW_HOME: $AIRFLOW_HOME; git rev-parse HEAD; test -x .venv-airflow/bin/airflow || { echo ERROR: Airflow executable missing; exit 3; }; test -f $AIRFLOW_HOME/airflow.db || { echo ERROR: Existing metadata DB not found; exit 4; }; test $NYC_TAXI_USE_FIXTURE = 0 || { echo ERROR: Official data mode not selected; exit 5; }"
if errorlevel 1 goto failed

echo [3/10] Airflow child-process PATH and database connectivity
set "STAGE=Airflow child-process PATH"
%RUN% "%BOOT% || exit 1; echo Airflow: $(command -v airflow); echo Python: $(command -v python); test $(command -v airflow) = $PWD/.venv-airflow/bin/airflow && test $(command -v python) = $PWD/.venv-airflow/bin/python && airflow version"
if errorlevel 1 goto failed

set "STAGE=Airflow database check"
%RUN% "%BOOT% && .venv-airflow/bin/airflow db check"
if errorlevel 1 goto failed

echo [4/10] Webserver startup
set "STAGE=Webserver health or port conflict"
%RUN% "set -o pipefail; curl -fsS --max-time 5 http://127.0.0.1:8080/health | grep -q metadatabase"
if not errorlevel 1 goto web_wait
%RUN% "ss -H -ltn 'sport = :8080' | grep -q ."
if not errorlevel 1 goto port_busy
start "NYC Taxi Webserver" "%ComSpec%" /d /k call "%~f0" webserver
:web_wait
set "STAGE=Webserver startup timeout"
%RUN% "set -o pipefail; for i in $(seq 1 60); do if curl -fsS --max-time 3 http://127.0.0.1:8080/health 2>/dev/null | grep -q metadatabase; then echo Webserver HTTP ready; exit 0; fi; sleep 2; done; echo ERROR: Webserver health endpoint did not respond; exit 1"
if errorlevel 1 goto failed

echo [5/10] Scheduler startup
set "STAGE=Scheduler startup"
rem A DagFileProcessorManager is not the scheduler parent. Never kill processes here.
%RUN% "set -o pipefail; pgrep -u $(id -u) -af '^([^ ]*/python[0-9.]* )?([^ ]*/)?airflow scheduler( |$)' | grep -v ' -- '"
if not errorlevel 1 goto scheduler_wait
echo No main scheduler process detected. Starting scheduler.
start "NYC Taxi Scheduler" "%ComSpec%" /d /k call "%~f0" scheduler
:scheduler_wait
set "STAGE=Scheduler heartbeat timeout"
%RUN% "%BOOT% || exit 1; for i in $(seq 1 40); do if (pgrep -u $(id -u) -af '^([^ ]*/python[0-9.]* )?([^ ]*/)?airflow scheduler( |$)' | grep -v ' -- ') >/dev/null 2>&1 && .venv-airflow/bin/airflow jobs check --job-type SchedulerJob --local >/dev/null 2>&1; then echo Scheduler heartbeat ready; exit 0; fi; sleep 2; done; .venv-airflow/bin/airflow jobs check --job-type SchedulerJob --local; exit 1"
if errorlevel 1 goto failed

echo [6/10] Final health check
set "STAGE=Final health endpoint"
%RUN% "%BOOT% && curl -fsS --max-time 10 http://127.0.0.1:8080/health && echo && .venv-airflow/bin/airflow jobs check --job-type SchedulerJob --local"
if errorlevel 1 goto failed

echo [7/10] Spark History Server startup
set "STAGE=Spark History Server preflight"
%RUN% "%HBOOT% || exit 1; echo Spark home: $SPARK_HOME; echo Event logs: $PWD/outputs/spark-events"
if errorlevel 1 goto failed
set "STAGE=Spark History Server health or port conflict"
%RUN% "curl -fsS --max-time 5 http://127.0.0.1:18080/api/v1/applications -o /dev/null"
if not errorlevel 1 goto history_wait
%RUN% "ss -H -ltn 'sport = :18080' | grep -q ."
if not errorlevel 1 goto history_busy
start "NYC Taxi Spark History" "%ComSpec%" /d /k call "%~f0" history
:history_wait
set "STAGE=Spark History Server startup timeout"
%RUN% "for i in $(seq 1 60); do if curl -fsS --max-time 3 http://127.0.0.1:18080/api/v1/applications -o /dev/null 2>/dev/null; then echo Spark History API ready; exit 0; fi; sleep 2; done; echo ERROR: History Server API did not respond; exit 1"
if errorlevel 1 goto failed

echo [8/10] Windows loopback connectivity
set "STAGE=Windows Airflow HTTP connection"
curl.exe --noproxy "*" --fail --silent --show-error --max-time 10 http://127.0.0.1:8080/health
if errorlevel 1 goto failed
echo.
set "STAGE=Windows Spark History HTTP connection"
curl.exe --noproxy "*" --fail --silent --show-error --max-time 10 http://127.0.0.1:18080/api/v1/applications -o NUL
if errorlevel 1 goto failed
set "STAGE=Final Scheduler health"
%RUN% "%BOOT% && .venv-airflow/bin/airflow jobs check --job-type SchedulerJob --local"
if errorlevel 1 goto failed

echo [9/10] Opening both dashboards
start "" "http://127.0.0.1:8080"
start "" "http://127.0.0.1:18080"
echo [10/10] Opening VS Code in WSL
%RUN% "cd /home/muhammed_ml/Projects/NYC-Taxi-Big-Data-Pipeline && command -v code >/dev/null 2>&1 && code --new-window ."
if errorlevel 1 (
    echo WARNING: VS Code could not be opened automatically.
    echo Install the Microsoft WSL extension and ensure the code command is available in Ubuntu.
    echo Open the repository manually in WSL mode. Airflow and Spark remain available.
) else (
    echo VS Code launch requested. Check the WSL: Ubuntu indicator in the editor.
)
echo Keep the service windows open. Existing DAG runs and Spark event logs are preserved.
echo No new DAG run was triggered and no DAG state was manually reset.
pause
exit /b 0

:webserver
echo === Airflow Webserver - one worker ===
%RUN% "set -o pipefail; %BOOT% || exit 1; export AIRFLOW__WEBSERVER__WORKERS=1; .venv-airflow/bin/airflow webserver --hostname 127.0.0.1 --port 8080 2>&1 | tee -a /home/muhammed_ml/nyc-taxi-verification/airflow-webserver.log"
echo Webserver exited with code %errorlevel%
exit /b

:scheduler
echo === Airflow Scheduler ===
%RUN% "set -o pipefail; %BOOT% || exit 1; echo Scheduler CLI: $(command -v airflow); test $(command -v airflow) = $PWD/.venv-airflow/bin/airflow || exit 1; airflow scheduler 2>&1 | tee -a /home/muhammed_ml/nyc-taxi-verification/airflow-scheduler.log"
set "SCHED_RC=%errorlevel%"
echo Scheduler exited with code %SCHED_RC%
echo See airflow-scheduler.log for the exit reason.
exit /b %SCHED_RC%

:history
echo === Spark History Server - IPv4 ===
%RUN% "set -o pipefail; %HBOOT% || exit 1; $SPARK_HOME/bin/spark-class org.apache.spark.deploy.history.HistoryServer 2>&1 | tee -a /home/muhammed_ml/nyc-taxi-verification/spark-history.log"
set "HIST_RC=%errorlevel%"
echo History Server exited with code %HIST_RC%
exit /b %HIST_RC%

:history_busy
echo ERROR: Port 18080 is occupied but the Spark History API is not responding.
%RUN% "ss -ltnp 'sport = :18080'"
echo No process has been stopped. Inspect the existing History Server window.
pause
exit /b 1

:port_busy
echo ERROR: Port 8080 is occupied but Airflow health is not ready.
echo Do not kill an unknown process. Inspect the existing service window.
%RUN% "ss -ltnp 'sport = :8080'"
pause
exit /b 1

:failed
set "RC=%errorlevel%"
echo.
echo ERROR at stage: %STAGE%
echo Exit code: %RC%
echo Copy this entire window and any service-window error for review.
echo No project data or database has been deleted.
pause
exit /b 1
