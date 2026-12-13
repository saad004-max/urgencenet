# UrgenceNet.ma – Big Data pipeline for a hospital network

Emergency-room events → **Kafka** → **Spark** (Core/RDD, SQL, Structured Streaming) → **MinIO** data lake
(Bronze → Silver → Gold, Parquet then Delta Lake) → graph analysis with **GraphFrames** and **GraphX**,
plus a **Streamlit** dashboard. The data comes from the course generator `data/producer.py` and the facility
referential `data/facilities.json` (synthetic, pseudonymised patient ids).

```
producer.py ──► Kafka (topic urgences, 3 partitions) ──► Spark Structured Streaming ──► MinIO lake
                                                              │                         bronze / silver / gold
 history (50 000 events) ──► Spark batch (RDD, DataFrames) ───┘                              │
                                                       GraphFrames (PySpark) + GraphX (Scala) ┘──► Streamlit UI
```

## 1. Quick start (Windows)

Requirements: **Docker Desktop** (running), **Git for Windows** (provides Git Bash), **Python 3.10+** on the PATH.

```bash
# Git Bash, in this folder (the one containing docker-compose.yml)
./run.sh all          # or double-click run.bat
```
`all` runs, in order: containers → readiness checks → data load → batch (Parts 1-3) → streaming (Parts 4-5) →
graphs (Part 6) → dashboard (http://localhost:8501). The first run downloads Docker images and Spark packages
(several minutes); a full run takes roughly 15-20 minutes.

| Command | Effect |
|---|---|
| `./run.sh start` | containers, waits for MinIO / 2 Spark workers / Kafka topic, numpy in Spark containers, deps, data upload |
| `./run.sh batch` | Part 1 (session), Part 2 (RDD), Part 3 (DataFrames/SQL, Silver history) |
| `./run.sh stream` | producer + Part 4 (Bronze) + Part 5 (Silver, Delta Gold) + Gold check |
| `./run.sh graph` | Part 6: GraphFrames, GraphX (via `spark-shell`), figures in `report/` |
| `./run.sh ui` | Streamlit dashboard |
| `./run.sh status` | containers, Spark applications, lake content |
| `./run.sh stop` | stop jobs, producer and containers (data kept) |
| `./run.sh reset` | stop and **delete the lake** for a clean start |

Tunables: `STREAM_SECONDS=240`, `BRONZE_SECONDS=60`, `RATE=20` (events/s), `SPEED=60` (simulated time runs 60x faster, so a
10-minute watermark is visible in 10 s), `DAG_WAIT=5` (seconds Part 2 stays
alive; use `DAG_WAIT=60 ./run.sh batch` to capture the DAG at http://localhost:4040).
Every job writes its output to `logs/`.

## 2. Repository layout
```
docker-compose.yml   Kafka (KRaft), topic init, MinIO, Spark master + 2 workers
run.sh / run.bat     one-command launcher
submit.sh            spark-submit wrapper (packages + S3A/Delta config)
data/                producer.py + facilities.json (course files), upload_to_minio.py, requirements.txt
spark/               common.py, part1..part6 (PySpark), part5_gold_check.py
graphx/              Scala/sbt project (GraphXAnalysis.scala)
viz/                 part6_viz.py (NetworkX sub-graph + GraphX vs GraphFrames table)
ui/                  Streamlit dashboard (app.py)
report/              figures and CSV produced by Part 6
```

## 3. Versions (compatibility)
| Component | Version |
|---|---|
| Spark standalone (master + 2 workers) | 3.5.1 (`apache/spark:3.5.1-python3`) |
| Scala (GraphX) | 2.12.18 (must match the Spark 3.5 build) |
| Kafka (KRaft) | 3.7.0 (`apache/kafka`) |
| Delta Lake | `io.delta:delta-spark_2.12:3.2.0` |
| S3A / MinIO | `hadoop-aws:3.3.4`, `aws-java-sdk-bundle:1.12.262`; MinIO image `bitnamilegacy/minio` |
| GraphFrames | `graphframes:graphframes:0.8.3-spark3.5-s_2.12` (repo `https://repos.spark-packages.org`) |
| Kafka source | `spark-sql-kafka-0-10_2.12:3.5.1` |

Packages are passed by `submit.sh` (`--packages`); nothing to install in the cluster except **numpy** in the Spark
containers (needed by GraphFrames' Python wrapper; `./run.sh start` does it).

## 4. Services and endpoints
| Service | URL / address | Notes |
|---|---|---|
| Spark Master UI | http://localhost:8080 | 2 workers must be ALIVE |
| Spark application UI | http://localhost:4040 | DAG / stages while a job runs |
| MinIO S3 API | http://localhost:9000 | `minioadmin` / `minioadmin123`, bucket `lake` |
| Kafka (from host) | localhost:9094 | inside Docker: `kafka:9092` |
| Dashboard | http://localhost:8501 | `streamlit run ui/app.py` |

## 5. Data lake layout (`lake` bucket)
```
bronze/reference/facilities.json      bronze/history/urgences_history.jsonl     bronze/urgences_raw/   (JSON from Kafka)
silver/urgences_history/ (batch, by city)    silver/urgences_clean/ (streaming, by city+date)
gold/kpi_facility_10min/ (Delta)             gold/graph_export/{vertices,edges}
gold/graph_analysis/{facility_metrics_graphframes,graphx_metrics,anomalies,motifs}   (by hospital_group)
checkpoints/
```
List the lake: `python data/upload_to_minio.py --list`.

## 5b. The data (course files)
`data/facilities.json` (40 facilities: 4 CHU, 8 regional hospitals, 13 clinics, 15 health centres; groups GHT-Atlantique =
Casablanca, GHT-Nord = Rabat + Tanger, GHT-Sud = Marrakech) and `data/producer.py` come with the assignment: do not regenerate them.
`./run.sh start` writes `data/.dataset`; if it finds a different data set it wipes the old lake and Kafka topic first.
- History: `python data/producer.py --mode file --n 50000 --output data/urgences_history.jsonl` (7 days from 2026-11-09, ~12 500 visits).
- Stream: `--mode kafka --rate 20 --speed 60 --bootstrap localhost:9094` (the course default is port 9092; this stack publishes 9094 to the host).
  `--dry-run` prints events instead of sending them.
- Built-in data problems (what Parts 3 and 6 must find): ~5 % late events (they keep their *original* `event_time`, they just arrive late),
  ~2 % duplicates, `wait_minutes` typed as "hhmm" (115 for 1 h 15, ~1 % of waits >= 60 min), visits triaged but never taken in charge
  (patients who left, ~324 in the history), transfers to a facility itself or to an unknown id (F-041..F-049), and the planted network cases below.

## 6. Running part by part (manual, Git Bash)
Always run from this folder. Before each Spark job make sure no old application holds the cores
(http://localhost:8080, or `./run.sh status`).
```bash
./run.sh start                                              # once
MSYS_NO_PATHCONV=1 ./submit.sh spark/part1_session.py       # Part 1
python data/producer.py --mode file --n 50000 --output data/urgences_history.jsonl   # history (once)
MSYS_NO_PATHCONV=1 ./submit.sh spark/part2_rdd.py 60        # Part 2 (60 = seconds kept alive for the DAG)
MSYS_NO_PATHCONV=1 ./submit.sh spark/part3_sql.py           # Part 3
python data/producer.py --mode kafka --rate 20 --speed 60 --bootstrap localhost:9094   # terminal B, keep running
MSYS_NO_PATHCONV=1 ./submit.sh spark/part4_streaming.py raw,counts      # also: bronze | watermark
MSYS_NO_PATHCONV=1 ./submit.sh spark/part5_pipeline.py silver,tumbling  # also: sliding | session
MSYS_NO_PATHCONV=1 ./submit.sh spark/part5_gold_check.py
MSYS_NO_PATHCONV=1 ./submit.sh spark/part6_graphframes.py
```
**GraphX** is run with `spark-shell` (no sbt needed): `./run.sh graph` does it; the Scala source is
`graphx/src/main/scala/GraphXAnalysis.scala` and also builds with `sbt package` + `./submit.sh --class GraphXAnalysis <jar>`.

**Restart proof (Part 5):** stop the Part 5 job, keep the producer running 2 minutes, start Part 5 again, then compare:
```bash
python data/upload_to_minio.py --list | grep offsets        # checkpoint offsets
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group urgencenet-tumbling
```
Spark does not commit offsets to Kafka: the checkpoint is the source of truth, so `--describe` shows no committed lag.
Row counts before/after the restart come from `part5_gold_check.py` (`duplicates=0`).

## 7. Dashboard
`pip install -r ui/requirements.txt && streamlit run ui/app.py` – tabs: overview, waiting times and priorities,
real-time KPIs (Delta Gold, auto-refresh), transfer network (interactive graph, inter-group heatmap, metrics),
anomalies, data-lake inventory. Env overrides: `LAKE_URI`, `MINIO_ENDPOINT`, `MINIO_USER`, `MINIO_PASSWORD`.

## 8. Part 6 – graph model and rules
Vertices: `P-…` patients, `F-…` facilities, `D-<group>-<service>` departments (each with `type`, `hospital_group`).
Edges: `ADMITTED_AT`, `TREATED_IN`, `HAS_DEPARTMENT`, `TRANSFERRED_TO` (with visit_id, patient_id, event_time).
Self-transfers and transfers to unknown facilities are **reported as data errors and excluded** from motifs, degrees and GraphX.
Centrality describes network structure (CHUs are hubs by design), not a malfunction. GraphX's built-in `pageRank` ignores
edge weights, so a weighted variant is also computed (`pagerank_weighted`).

Rules (constants at the top of `spark/part6_graphframes.py`; output `gold/graph_analysis/anomalies`, column `severity`):
| Rule | Threshold | Severity | Result on the course data |
|---|---|---|---|
| `DATA_SELF_TRANSFER` / `DATA_UNKNOWN_FACILITY` | A→A / destination not in the referential | ERREUR | 3 / 4 |
| `PATIENT_MANY_TRANSFERS` | ≥ 4 transfers | ALERTE | 3 (two planted chains of 4-5 transfers repeated; one natural patient) |
| `LOOP_A_B_A` | same patient A→B→A within 24 h, **no CHU involved** | ALERTE | 10, all F-005 ⇄ F-014 (planted) |
| `LOOP_VIA_CHU` | same, one end is a CHU | INFO | 24 : return to the origin after a CHU opinion, legitimate (a naive loop rule would flag them wrongly) |
| `CROSS_GROUP_NOT_CHU` | inter-group transfer to a non-CHU | ALERTE | 8, all F-026 → F-013 (planted) |
| `CROSS_GROUP_RETURN` | same, but the patient is returning to the facility it came from (≤ 24 h) | INFO | 2 : legitimate |
| `LOW_IN_GROUP_SHARE` | ≥ 10 transfers received and < 75 % from the facility's own group | ALERTE | F-013 (73 %) |
| `HIGH_DEGREE_FOR_TYPE` | degree z-score **inside the facility type** > 2 and degree ≥ 15 | ALERTE | F-027 (hub clinic, 52 incoming vs ≤ 12 for other clinics) + F-026, F-010 |
| `NOMAD_PATIENT` | ≥ 4 facilities within 48 h and ≥ 8 spontaneous visits, no transfer between them | ALERTE | 2 (P-13872 planted; P-05364 natural) |

Relevance of the rules (for the report): a global "degree > mean + 2σ" only returns the CHUs and misses the hub clinic, hence the
per-type z-score; at 4 facilities in 48 h alone the nomad rule flags 14 patients for one real case, hence the extra visit-count
condition; the in-group share threshold (75 %) was calibrated on this data (at 70 % nothing is flagged), so it may not transfer to other data.
F-026 (sender of the inter-group transfers) and F-010 (small centre) are hub-rule alerts that are explained by planted cases or noise.

## 9. Troubleshooting
| Symptom | Fix |
|---|---|
| `failed to connect to the docker API` | start Docker Desktop and wait for "Engine running" |
| `no configuration file provided` / `./run.sh: No such file` | you are in the wrong folder; `cd` to the one containing `docker-compose.yml` |
| `TLS handshake timeout` while pulling | unstable network: switch network/disable VPN, `docker pull <image>` one by one, retry |
| `minio/minio` or `minio/mc` "pull access denied" | those public images were withdrawn; the compose file uses `bitnamilegacy/minio`; the Windows `mc.exe` is gone too, so uploads use `data/upload_to_minio.py` |
| New data set (different `facilities.json`/`producer.py`) behaves strangely | `./run.sh reset` then `./run.sh all` (the launcher also does it automatically when `data/.dataset` changes) |
| `container name "/minio" already in use` | `docker rm -f minio` (or `./run.sh stop` then `start`) |
| `Initial job has not accepted any resources` | an old Spark app holds the cores: `./run.sh status`, kill it on :8080 or run `./run.sh stop` |
| `No module named 'numpy'` in Part 6 | `docker exec -u root <spark-container> python3 -m pip install numpy` (master and both workers) |
| Empty streaming tables | the producer is not running, or Part 5 has not completed a micro-batch yet (wait 1-2 min) |
| `.sh` fails with `\r` errors | CRLF line endings: `.gitattributes` forces LF; run `git add --renormalize .` |
| Console UI of MinIO (9001) blank | not needed; use `python data/upload_to_minio.py --list` |

## 10. Deliverables checklist (screenshots)
Spark Master UI with 2 workers (:8080) · DAG and stages (Parts 2-3, :4040) · `explain(True)` (Part 3 output) ·
console with several micro-batches (Part 4) · lake listing (`python data/upload_to_minio.py --list`) showing
bronze/silver/gold · `DESCRIBE HISTORY` and `kafka-consumer-groups` (Part 5) · Part 6: graph model, GraphFrames motifs,
GraphX result, inter-group transfer check, degree comparison, Parquet exports, `report/subgraph_*.png`.
