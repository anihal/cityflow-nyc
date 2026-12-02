#!/usr/bin/env bash
# Local demo: start the stack, load local data into Postgres, replay trips into Kafka,
# stream 15-minute zone demand into Postgres, and open the dashboard.
#
#   scripts/demo.sh          start (safe to rerun)
#   scripts/demo.sh stop     stop the replay and stream this script started (not the stack)
#
# Settings (environment variables):
#   DEMO_REPLAY_FILE     TLC Parquet file to replay (default: first file under data/raw/tlc)
#   DEMO_REPLAY_LIMIT    events to send (default 50000)
#   DEMO_REPLAY_SPEEDUP  event-time seconds per wall second (default 600)
#   DEMO_REPLAY_AGAIN=1  replay again after a finished replay (adds to the stream counts)
#   DEMO_FORCE_LOAD=1    load every dataset again, even when its files did not change
#   DEMO_NO_OPEN=1       do not open the browser
#
# State, logs and PID files live in .demo/ (git-ignored).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

STATE="$ROOT/.demo"
DASHBOARD_URL="http://127.0.0.1:8501"
REPLAY_PID="$STATE/replay.pid"
REPLAY_LOG="$STATE/replay.log"
REPLAY_DONE="$STATE/replay.done"
# The repo mounts at /opt/cityflow in the spark container, so these paths are shared.
STREAM_PID_IN_CONTAINER="/opt/cityflow/.demo/stream.pid"
STREAM_LOG_IN_CONTAINER="/opt/cityflow/.demo/stream.log"
STREAM_LOG="$STATE/stream.log"
# Load order: zones first (other tables join on it), runs last.
DATASETS=(zones zone_hour weather_hourly subway_zone_hour demand_baseline forecasts
  forecast_metrics runs)

log() { printf '[demo] %s\n' "$*"; }
die() { printf '[demo] error: %s\n' "$*" >&2; exit 1; }

python_bin() {
  if [[ -x "$ROOT/.venv/bin/python" ]]; then
    echo "$ROOT/.venv/bin/python"
  else
    command -v python3 || die "no .venv/bin/python and no python3 on PATH"
  fi
}

load_env() {
  [[ -f "$ROOT/.env" ]] || die "no .env; run: cp .env.example .env"
  set -a
  # shellcheck disable=SC1091
  . "$ROOT/.env"
  set +a
  # Host-side tools reach the stack on the published 127.0.0.1 ports.
  export CITYFLOW_POSTGRES_DSN="postgresql://${POSTGRES_USER:-cityflow}:${POSTGRES_PASSWORD}@127.0.0.1:5432/${POSTGRES_DB:-cityflow}"
  export CITYFLOW_KAFKA_BOOTSTRAP="127.0.0.1:9092"
  export PYTHONPATH="$ROOT/src${PYTHONPATH:+:$PYTHONPATH}"
  DATA_DIR="${CITYFLOW_DATA_DIR:-data}"
  [[ "$DATA_DIR" = /* ]] || DATA_DIR="$ROOT/$DATA_DIR"
}

# Wait until a compose service reports "healthy" (timeout in seconds).
wait_healthy() {
  local service="$1" timeout="${2:-180}" waited=0 cid status
  log "waiting for $service to be healthy"
  while :; do
    cid="$(docker compose ps -q "$service" 2>/dev/null || true)"
    status=""
    if [[ -n "$cid" ]]; then
      status="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{end}}' "$cid" 2>/dev/null || true)"
    fi
    [[ "$status" == "healthy" ]] && return 0
    ((waited >= timeout)) && die "$service is not healthy after ${timeout}s (status: ${status:-missing})"
    sleep 3
    waited=$((waited + 3))
  done
}

wait_topic() {
  local timeout=120 waited=0
  log "waiting for Kafka topic cityflow.trips.replay"
  until docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:29092 --describe --topic cityflow.trips.replay >/dev/null 2>&1; do
    ((waited >= timeout)) && die "topic cityflow.trips.replay missing after ${timeout}s"
    sleep 3
    waited=$((waited + 3))
  done
}

wait_dashboard() {
  local timeout=180 waited=0
  log "waiting for the dashboard at $DASHBOARD_URL"
  until curl -fs "$DASHBOARD_URL/_stcore/health" >/dev/null 2>&1; do
    ((waited >= timeout)) && die "dashboard not up after ${timeout}s; see: docker compose logs dashboard"
    sleep 3
    waited=$((waited + 3))
  done
}

# Upsert each dataset whose folder exists. Skip one whose files did not change since its
# last load (stamp file), unless DEMO_FORCE_LOAD=1.
load_data() {
  local py="$1" name path stamp
  mkdir -p "$STATE/loaded"
  for name in "${DATASETS[@]}"; do
    path="$("$py" -c "from cityflow.db.load import DATASETS; print(DATASETS['$name'].path)")"
    stamp="$STATE/loaded/$name"
    if [[ ! -d "$DATA_DIR/$path" ]]; then
      log "skip $name: $DATA_DIR/$path not found"
      continue
    fi
    if [[ -z "${DEMO_FORCE_LOAD:-}" && -f "$stamp" ]] \
      && [[ -z "$(find "$DATA_DIR/$path" -newer "$stamp" -print -quit)" ]]; then
      log "skip $name: loaded already, no changed files (DEMO_FORCE_LOAD=1 to reload)"
      continue
    fi
    log "load $name from $DATA_DIR/$path"
    "$py" -m cityflow.db.load "$name" --data-dir "$DATA_DIR"
    touch "$stamp"
  done
}

pid_alive() { [[ -f "$1" ]] && kill -0 "$(cat "$1")" 2>/dev/null; }

# Print "<pid> " for each process in the spark container that runs the stream job: the
# spark-submit JVM and its Python driver. "strea[m]" keeps grep and this shell off the list.
stream_pids() {
  docker compose exec -T spark bash -c '
    for f in /proc/[0-9]*/cmdline; do
      p="${f#/proc/}"; p="${p%/cmdline}"
      tr "\0" " " < "$f" 2>/dev/null | grep -q "streaming/zone_demand_strea[m][.]py" \
        && printf "%s " "$p"
    done; true' 2>/dev/null || true
}

start_stream() {
  if [[ -n "$(stream_pids)" ]]; then
    log "stream job already running in the spark container; not starting another"
    return
  fi
  log "start the stream job in the spark container (log: $STREAM_LOG)"
  # The job keeps its Kafka offsets in the checkpoint, so a restart does not count twice.
  docker compose exec -d -T spark bash -c "echo \$\$ > $STREAM_PID_IN_CONTAINER; \
    exec spark-submit /opt/cityflow/src/cityflow/streaming/zone_demand_stream.py \
      --max-offsets-per-trigger 20000 > $STREAM_LOG_IN_CONTAINER 2>&1"
}

pick_replay_file() {
  if [[ -n "${DEMO_REPLAY_FILE:-}" ]]; then
    echo "$DEMO_REPLAY_FILE"
    return
  fi
  local svc f
  # Yellow first: the anomaly baseline (demand_baseline) is built from yellow trips.
  for svc in yellow green; do
    f="$(find "$DATA_DIR/raw/tlc/$svc" -name '*.parquet' 2>/dev/null | sort | head -n 1)"
    [[ -n "$f" ]] && { echo "$f"; return; }
  done
  return 0
}

start_replay() {
  local py="$1" file service limit speedup
  if pid_alive "$REPLAY_PID"; then
    log "replay already running (pid $(cat "$REPLAY_PID")); log: $REPLAY_LOG"
    return
  fi
  if [[ -f "$REPLAY_DONE" && -z "${DEMO_REPLAY_AGAIN:-}" ]]; then
    log "replay finished before ($(cat "$REPLAY_DONE")); DEMO_REPLAY_AGAIN=1 to replay again"
    return
  fi
  file="$(pick_replay_file)"
  if [[ -z "$file" || ! -f "$file" ]]; then
    log "no TLC file to replay; download one with:"
    log "  $py -m cityflow.ingest --sources tlc --services yellow --start 2024-01 --end 2024-01"
    return
  fi
  # The service is the folder name: data/raw/tlc/<service>/<file>.parquet.
  service="$(basename "$(dirname "$file")")"
  limit="${DEMO_REPLAY_LIMIT:-50000}"
  speedup="${DEMO_REPLAY_SPEEDUP:-600}"
  rm -f "$REPLAY_DONE"
  log "replay $limit $service events from $file at ${speedup}x (log: $REPLAY_LOG)"
  # shellcheck disable=SC2016  # the inner script expands its own positional args
  nohup bash -c '
    "$1" -m cityflow.streaming.replay --file "$2" --service "$3" --limit "$4" --speedup "$5" &
    echo $! > "$6"
    wait $! && echo "$2" > "$7"
    rm -f "$6"' _ "$py" "$file" "$service" "$limit" "$speedup" "$REPLAY_PID" "$REPLAY_DONE" \
    >>"$REPLAY_LOG" 2>&1 &
  # Wait for the PID file, so a fast rerun sees the replay as running.
  for _ in 1 2 3 4 5 6 7 8 9 10; do
    [[ -f "$REPLAY_PID" ]] && break
    sleep 0.2
  done
}

open_dashboard() {
  log "dashboard: $DASHBOARD_URL"
  if [[ -z "${DEMO_NO_OPEN:-}" && "$(uname -s)" == "Darwin" ]]; then
    open "$DASHBOARD_URL" || true
  fi
}

cmd_start() {
  command -v docker >/dev/null || die "docker not found"
  load_env
  mkdir -p "$STATE"
  local py
  py="$(python_bin)"

  log "start the compose stack"
  docker compose up -d
  wait_healthy postgres
  wait_healthy kafka
  wait_topic

  load_data "$py"
  start_stream
  start_replay "$py"

  wait_healthy dashboard
  wait_dashboard
  open_dashboard
  log "stop the replay and stream with: make demo-stop"
}

cmd_stop() {
  local pids
  if pid_alive "$REPLAY_PID"; then
    log "stop replay (pid $(cat "$REPLAY_PID"))"
    kill "$(cat "$REPLAY_PID")" || true
  else
    log "no replay running"
  fi
  rm -f "$REPLAY_PID"

  # Stop only the stream this script started (its spark-submit PID is in .demo/stream.pid).
  if [[ -f "$STATE/stream.pid" ]] && command -v docker >/dev/null; then
    local mine pid
    mine="$(cat "$STATE/stream.pid")"
    pids="$(stream_pids)"
    if [[ " $pids " == *" $mine "* ]]; then
      log "stop stream job (container pid $mine)"
      # SIGINT to the Python driver: the job stops the query and records the run as stopped.
      for pid in $pids; do
        [[ "$pid" == "$mine" ]] || docker compose exec -T spark kill -INT "$pid" || true
      done
      for _ in $(seq 1 20); do
        [[ " $(stream_pids) " == *" $mine "* ]] || break
        sleep 1
      done
      if [[ " $(stream_pids) " == *" $mine "* ]]; then
        docker compose exec -T spark kill -TERM "$mine" || true
      fi
    else
      log "stream job from this demo is not running"
    fi
    rm -f "$STATE/stream.pid"
  else
    log "no stream job started by this demo"
  fi
}

case "${1:-start}" in
  start) cmd_start ;;
  stop) cmd_stop ;;
  *) die "usage: $0 [start|stop]" ;;
esac
