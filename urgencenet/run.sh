#!/usr/bin/env bash
# =====================================================================================
#  UrgenceNet.ma - one-command launcher  (Git Bash / WSL / Linux / macOS)
#  Usage:  ./run.sh <command>
#    all      start + batch + stream + graph + ui   (the whole project, in order)
#    start    containers + wait until ready + install deps + load data into MinIO
#    batch    Parts 1-3   (session, RDD, DataFrames/SQL)
#    stream   Parts 4-5   (producer + Bronze + Silver + Delta Gold + checks)
#    graph    Part 6      (GraphFrames + GraphX + figures)
#    ui       Streamlit dashboard  ->  http://localhost:8501
#    status   containers, Spark apps, lake content
#    stop     stop jobs/producer and containers (data kept)
#    reset    stop and DELETE the lake (clean start)
#  Tunables (env):  STREAM_SECONDS=240  BRONZE_SECONDS=60  RATE=20  SPEED=60  DAG_WAIT=5
# =====================================================================================
set -uo pipefail
cd "$(dirname "$0")"
export MSYS_NO_PATHCONV=1
mkdir -p logs report

STREAM_SECONDS=${STREAM_SECONDS:-240}
BRONZE_SECONDS=${BRONZE_SECONDS:-60}
RATE=${RATE:-20}
SPEED=${SPEED:-60}          # simulated-time acceleration of the Kafka producer (60 = 1 h of events per minute)
DATASET=official-v1       # stamp of the data files in use (data/facilities.json + data/producer.py from the course)
DAG_WAIT=${DAG_WAIT:-5}
PY=$(command -v python || command -v python3 || command -v py || true)

log()  { printf '\n\033[1;36m[%s] %s\033[0m\n' "$(date +%H:%M:%S)" "$*"; }
ok()   { printf '\033[1;32m✔ %s\033[0m\n' "$*"; }
warn() { printf '\033[1;33m! %s\033[0m\n' "$*"; }
die()  { printf '\033[1;31m✖ %s\033[0m\n' "$*"; exit 1; }
[ -n "$PY" ] || die "Python introuvable (installe Python 3 et relance)."

# ---------- readiness probes ----------
minio_ready()   { curl -sf http://localhost:9000/minio/health/live >/dev/null 2>&1; }
workers_ready() { curl -s http://localhost:8080/json/ 2>/dev/null | grep -Eq '"aliveworkers" *: *2'; }
topic_ready()   { docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list 2>/dev/null | grep -qx urgences; }
wait_for() {  # wait_for "<label>" <function> <timeout_s>
  local label=$1 fn=$2 t=$3 i=0
  printf 'Attente de %s ' "$label"
  until "$fn"; do
    i=$((i+3)); [ "$i" -ge "$t" ] && { echo; die "$label : pas prêt après ${t}s (voir: docker compose logs)"; }
    printf '.'; sleep 3
  done
  echo; ok "$label prêt"
}

# ---------- Spark helpers ----------
kill_apps() {  # stops every running Spark application (frees the cores)
  "$PY" - <<'PYEOF'
import json, urllib.request, urllib.parse
try:
    d = json.load(urllib.request.urlopen("http://localhost:8080/json/", timeout=5))
    for a in d.get("activeapps", []):
        try:
            urllib.request.urlopen(urllib.request.Request("http://localhost:8080/app/kill/",
                data=urllib.parse.urlencode({"id": a["id"], "terminate": "true"}).encode()), timeout=5)
            print("application arrêtée :", a["id"], a.get("name", ""))
        except Exception as e:
            print("kill:", a["id"], e)
except Exception as e:
    print("kill_apps ignoré :", e)
PYEOF
  docker exec spark-master sh -c 'pkill -f SparkSubmit >/dev/null 2>&1; true' >/dev/null 2>&1 || true
  sleep 3
}
submit_show() {  # run a job, show its output (also saved in logs/)
  local name; name=$(basename "$1" .py)
  log "Spark : $*"
  ./submit.sh "$@" 2>&1 | tee "logs/${name}.log"
  [ "${PIPESTATUS[0]}" -eq 0 ] || die "$name a échoué (voir logs/${name}.log)"
  ok "$name terminé"
}
run_for() {  # run_for <seconds> <script> [args] : runs a streaming job in background, then stops it
  local secs=$1; shift
  local name; name=$(basename "$1" .py)
  log "Spark streaming : $* (pendant ${secs}s)"
  ./submit.sh "$@" > "logs/${name}.log" 2>&1 &
  local pid=$!
  local i=0
  while [ "$i" -lt "$secs" ]; do
    sleep 5; i=$((i+5))
    if ! kill -0 "$pid" 2>/dev/null; then
      tail -25 "logs/${name}.log"; die "$name s'est arrêté prématurément (voir logs/${name}.log)"
    fi
    printf '.'
  done
  echo
  kill_apps
  wait "$pid" 2>/dev/null || true
  ok "$name arrêté proprement (logs/${name}.log)"
}

# ---------- producer ----------
start_producer() {
  stop_producer
  log "Producteur Kafka officiel (${RATE} événements/s, temps simulé x${SPEED})"
  "$PY" data/producer.py --mode kafka --rate "$RATE" --speed "$SPEED" --bootstrap localhost:9094 > logs/producer.log 2>&1 &
  echo $! > logs/producer.pid
  sleep 12   # the official producer warms its simulation up for a few seconds before sending
  kill -0 "$(cat logs/producer.pid)" 2>/dev/null || { tail -15 logs/producer.log; die "le producteur s'est arrêté (voir logs/producer.log)"; }
  ok "producteur lancé (pid $(cat logs/producer.pid))"
}
stop_producer() {
  [ -f logs/producer.pid ] && { kill "$(cat logs/producer.pid)" 2>/dev/null || true; rm -f logs/producer.pid; }
  pkill -f "data/producer.py" 2>/dev/null || true
}
cleanup() { echo; warn "Interruption : arrêt du producteur et des jobs Spark…"; stop_producer; kill_apps; exit 130; }
trap cleanup INT TERM

# ---------- commands ----------
dataset_changed() { [ "$(cat data/.dataset 2>/dev/null)" != "$DATASET" ]; }

cmd_start() {
  log "1/5  Docker"
  docker info >/dev/null 2>&1 || die "Docker Desktop n'est pas démarré. Lance-le, attends « Engine running », puis relance."
  [ -f data/facilities.json ] && [ -f data/producer.py ] || die "data/facilities.json et data/producer.py (fournis avec le sujet) sont requis."
  if dataset_changed && { [ -n "$(docker compose ps -aq 2>/dev/null)" ] || docker volume ls -q | grep -q 'minio-data$'; }; then
    warn "Nouveau jeu de données : l'ancien lac MinIO, ses checkpoints et l'ancien topic Kafka sont supprimés (aucun mélange)."
    docker compose down -v --remove-orphans
  fi
  log "2/5  Conteneurs"
  if ! docker compose up -d; then
    warn "Conteneurs en conflit : nettoyage puis nouvel essai"
    docker compose down --remove-orphans
    docker compose up -d || die "docker compose up a échoué"
  fi
  wait_for "MinIO"            minio_ready   120
  wait_for "2 workers Spark"  workers_ready 180
  wait_for "topic Kafka urgences" topic_ready 180

  log "3/5  numpy dans les conteneurs Spark (requis par GraphFrames)"
  for c in spark-master spark-worker-1 spark-worker-2; do
    docker exec "$c" python3 -c "import numpy" >/dev/null 2>&1 \
      || docker exec -u root "$c" python3 -m pip install -q numpy >/dev/null 2>&1 \
      || warn "numpy non installé dans $c (installe-le à la main si la Partie 6 échoue)"
  done
  ok "numpy ok"

  log "4/5  Dépendances Python locales"
  if [ ! -f logs/.deps_ok ]; then
    "$PY" -m pip install -q -r data/requirements.txt -r viz/requirements.txt -r ui/requirements.txt \
      && touch logs/.deps_ok || warn "pip a signalé un problème (souvent sans gravité si les paquets sont déjà là)"
  fi
  ok "dépendances ok"

  log "5/5  Données"
  if dataset_changed; then rm -f data/urgences_history.jsonl; fi
  [ -f data/urgences_history.jsonl ] || "$PY" data/producer.py --mode file --n 50000 --output data/urgences_history.jsonl
  echo "$DATASET" > data/.dataset
  "$PY" data/upload_to_minio.py || die "envoi vers MinIO impossible"
  ok "lac prêt : http://localhost:8080 (Spark)"
}

cmd_batch() {
  kill_apps
  submit_show spark/part1_session.py
  submit_show spark/part2_rdd.py "$DAG_WAIT"
  submit_show spark/part3_sql.py
}

cmd_stream() {
  kill_apps
  start_producer
  run_for "$BRONZE_SECONDS" spark/part4_streaming.py bronze
  run_for "$STREAM_SECONDS" spark/part5_pipeline.py silver,tumbling
  submit_show spark/part5_gold_check.py
  stop_producer
}

cmd_graph() {
  kill_apps
  submit_show spark/part6_graphframes.py
  log "GraphX (spark-shell, sans sbt)"
  cat graphx/src/main/scala/GraphXAnalysis.scala > graphx/run_in_shell.scala
  echo 'GraphXAnalysis.main(Array("s3a://lake")); System.exit(0)' >> graphx/run_in_shell.scala
  docker exec -w /opt/project spark-master /opt/spark/bin/spark-shell \
    --master spark://spark-master:7077 --conf spark.driver.host=spark-master --conf spark.jars.ivy=/tmp/.ivy \
    --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 --conf spark.hadoop.fs.s3a.access.key=minioadmin \
    --conf spark.hadoop.fs.s3a.secret.key=minioadmin123 --conf spark.hadoop.fs.s3a.path.style.access=true \
    --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
    --packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
    -i graphx/run_in_shell.scala < /dev/null 2>&1 | tee logs/graphx.log
  [ "${PIPESTATUS[0]}" -eq 0 ] || warn "GraphX a signalé une erreur (voir logs/graphx.log)"
  log "Figures du graphe"
  for g in GHT-Atlantique GHT-Nord GHT-Sud; do "$PY" viz/part6_viz.py "$g" > "logs/viz_$g.log" 2>&1 && ok "report/subgraph_$g.png" || warn "viz $g : voir logs/viz_$g.log"; done
}

cmd_ui() {
  log "Dashboard : http://localhost:8501  (Ctrl-C pour quitter)"
  ( sleep 5; cmd //c start http://localhost:8501 || xdg-open http://localhost:8501 || open http://localhost:8501 ) >/dev/null 2>&1 &
  "$PY" -m streamlit run ui/app.py --server.headless true
}

cmd_status() {
  docker compose ps
  echo; curl -s http://localhost:8080/json/ | "$PY" -c "import sys,json; d=json.load(sys.stdin); print('workers vivants:', d['aliveworkers'], '| applications actives:', [a['name'] for a in d['activeapps']])" 2>/dev/null || warn "Spark master injoignable"
  echo; "$PY" data/upload_to_minio.py --list 2>/dev/null | head -60 || true
}
cmd_stop()  { stop_producer; kill_apps; docker compose down; ok "arrêté (données conservées)"; }
cmd_reset() { stop_producer; docker compose down -v --remove-orphans; rm -f logs/.deps_ok data/urgences_history.jsonl data/.dataset; ok "tout est effacé (lac inclus). Relance : ./run.sh all"; }

cmd_all() {
  cmd_start; cmd_batch; cmd_stream; cmd_graph
  log "Pipeline terminé. Lancement du dashboard."
  cmd_ui
}

main() {
  case "${1:-help}" in
    all) cmd_all ;; start) cmd_start ;; batch) cmd_batch ;; stream) cmd_stream ;; graph) cmd_graph ;;
    ui) cmd_ui ;; status) cmd_status ;; stop) cmd_stop ;; reset) cmd_reset ;;
    *) sed -n '2,19p' "$0" ;;
  esac
}
if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then main "$@"; fi
