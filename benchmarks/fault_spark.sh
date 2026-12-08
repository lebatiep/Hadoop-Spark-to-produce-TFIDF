#!/usr/bin/env bash
# Run from the repository root with a 500-document job that writes a fresh output path.
set -euo pipefail

if [[ $# -lt 3 || $2 != -- ]]; then
    echo 'Usage: bash benchmarks/fault_spark.sh EVIDENCE_DIR -- JOB_COMMAND [ARG ...]' >&2
    exit 2
fi
evidence=$1
shift 2
worker=${SPARK_FAULT_WORKER:-spark-worker-2}
ui=${SPARK_UI_URL:-http://localhost:4040}
active_timeout=${SPARK_ACTIVE_TIMEOUT:-120}
python=${PYTHON:-python3}
if ! [[ $active_timeout =~ ^[1-9][0-9]*$ ]]; then
    echo 'SPARK_ACTIVE_TIMEOUT must be a positive integer.' >&2
    exit 2
fi
command -v "$python" >/dev/null
command -v docker >/dev/null
if [[ -e $evidence ]]; then
    echo 'Choose a new evidence directory to preserve earlier results.' >&2
    exit 2
fi
if [[ $(docker inspect -f '{{.State.Running}}' "$worker") != true ]]; then
    echo "Worker $worker must already be running." >&2
    exit 1
fi
worker_host=$(docker inspect -f '{{.Config.Hostname}} {{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}' "$worker")
"$python" - "$ui" <<'PY'
import json
import sys
import urllib.error
import urllib.request

try:
    with urllib.request.urlopen(sys.argv[1].rstrip('/') + '/api/v1/applications', timeout=2) as response:
        if json.load(response):
            sys.exit('Spark UI already hosts an application. Finish it or select a free driver UI port.')
except (OSError, ValueError):
    pass
PY
mkdir -p "$evidence"
started_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
stopped=0
job_pid=
cleanup() {
    result=$?
    trap - EXIT INT TERM
    if [[ -n $job_pid ]] && kill -0 "$job_pid" 2>/dev/null; then
        kill "$job_pid" 2>/dev/null || true
        wait "$job_pid" 2>/dev/null || true
        echo 'Job client interrupted. Check the Spark UI and cancel any surviving application.' >&2
    fi
    docker logs --since "$started_at" "$worker" > "$evidence/worker.log" 2>&1 || true
    if [[ $stopped == 1 ]]; then
        if ! docker start "$worker" > "$evidence/restart.log" 2>&1; then
            echo "Worker restart failed. Run docker start $worker." >&2
            result=1
        fi
    fi
    exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

printf '%q ' "$@" > "$evidence/command.txt"
printf '\n' >> "$evidence/command.txt"
"$@" > "$evidence/job.log" 2>&1 &
job_pid=$!
deadline=$((SECONDS + active_timeout))
while true; do
    if ! kill -0 "$job_pid" 2>/dev/null; then
        echo 'Job finished before an active task was detected on the target worker. No fault was injected.' >&2
        exit 1
    fi
    # Match an executor with active tasks to this worker before injecting the fault.
    if "$python" - "$ui" "$worker_host" > "$evidence/active_executor.json" <<'PY'
import json
import sys
import urllib.error
import urllib.parse
import urllib.request

base = sys.argv[1].rstrip('/') + '/api/v1'
hosts = set(sys.argv[2].split())

def read_json(url):
    with urllib.request.urlopen(url, timeout=2) as response:
        return json.load(response)

try:
    for app in read_json(base + '/applications'):
        app_id = urllib.parse.quote(app['id'], safe='')
        for executor in read_json(base + '/applications/' + app_id + '/executors'):
            host = executor.get('hostPort', '').rsplit(':', 1)[0]
            if executor.get('isActive') and executor.get('activeTasks', 0) > 0 and host in hosts:
                print(json.dumps({'application': app['id'], 'executor': executor}, indent=2))
                sys.exit(0)
except (OSError, ValueError, KeyError):
    pass
sys.exit(1)
PY
    then
        break
    fi
    if (( SECONDS >= deadline )); then
        echo "Timed out waiting for active tasks on $worker. Check SPARK_UI_URL and workload size." >&2
        exit 1
    fi
    sleep 1
done

# Set this first so cleanup restarts the worker even when docker stop is interrupted.
if ! kill -0 "$job_pid" 2>/dev/null; then
    echo 'Job finished before worker stop. No fault was injected.' >&2
    exit 1
fi
stopped=1
date -u +%Y-%m-%dT%H:%M:%SZ > "$evidence/stop_time.txt"
docker stop --time 0 "$worker" > "$evidence/stop.log"
echo "Stopped $worker with active tasks. Capture Spark UI 8080/4040 showing task rescheduling."
if wait "$job_pid"; then
    job_pid=
else
    job_pid=
    echo "Job failed after worker stop. Inspect $evidence/job.log." >&2
    exit 1
fi
echo 'Job completed after worker stop. Compare its output with a healthy run before marking T29 done.'
