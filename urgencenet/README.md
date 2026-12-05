# UrgenceNet.ma – Big Data pipeline (Kafka · Spark · MinIO/Delta · GraphX/GraphFrames)

## Versions (compatibility matrix)
| Component | Version |
|---|---|
| Spark (master + 2 workers, standalone) | 3.5.1 (`apache/spark:3.5.1-python3`) |
| Scala (GraphX job) | 2.12.18 (must match the Spark 3.5 build) |
| Kafka (KRaft) | 3.7.0 (`apache/kafka`) |
| Delta Lake | `io.delta:delta-spark_2.12:3.2.0` |
| S3A / MinIO | `hadoop-aws:3.3.4` + `aws-java-sdk-bundle:1.12.262` |
| GraphFrames | `graphframes:graphframes:0.8.3-spark3.5-s_2.12` (from https://repos.spark-packages.org) |
| Kafka source | `spark-sql-kafka-0-10_2.12:3.5.1` |

All packages are passed by `submit.sh` (`--packages`), nothing to install by hand in the cluster.
Streaming dedup uses `dropDuplicatesWithinWatermark` (Spark >= 3.5).

## Layout
```
docker-compose.yml     Kafka, topic init, MinIO, mc (bucket lake), Spark master + 2 workers, Jupyter
submit.sh              spark-submit wrapper (packages + S3A/Delta config)
data/                  gen_facilities.py, producer.py, requirements.txt
spark/                 common.py + part1..part6 (PySpark), part5_gold_check.py
graphx/                Scala/sbt project (GraphXAnalysis.scala)
viz/                   part6_viz.py (NetworkX sub-graph + GraphX vs GraphFrames table)
report/                outputs of the viz script
```

## 0. Start
```bash
docker compose up -d
pip install -r data/requirements.txt
python data/gen_facilities.py                       # -> data/facilities.json (40 lines)
docker exec mc mc cp /data/facilities.json local/lake/bronze/reference/facilities.json
```
Check: Spark Master http://localhost:8080 (2 workers ALIVE), MinIO console http://localhost:9001
(`minioadmin` / `minioadmin123`, bucket `lake`), topic: 
`docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic urgences`

## Part 1
`./submit.sh spark/part1_session.py` -> Spark version, master, appName, `defaultParallelism`.

## Part 2 (RDD) – Jalon 1
```bash
python data/producer.py --mode file --n 50000        # -> data/urgences_history.jsonl
docker exec mc mc cp /data/urgences_history.jsonl local/lake/bronze/history/
./submit.sh spark/part2_rdd.py                       # DAG: http://localhost:4040 (app stays alive 60 s)
```
## Part 3 (DataFrames / SQL)
`./submit.sh spark/part3_sql.py` -> tables, dedup counts, coherence check, Silver Parquet (partitioned by city),
`explain(True)` (BroadcastHashJoin, then SortMergeJoin with broadcast disabled), UDF vs `when/otherwise` timings.

## Part 4 (Structured Streaming) – Jalon 2
```bash
python data/producer.py --mode kafka --rate 20       # terminal 1 (host -> localhost:9094)
./submit.sh spark/part4_streaming.py                 # terminal 2: raw,bronze,counts,watermark
# or only some queries:  ./submit.sh spark/part4_streaming.py raw,counts
```
The producer runs simulated time 60x faster than real time (`--speedup`), so a 10-minute watermark is
visible in ~10 s. Late events (5 %, up to 15 min) beyond the watermark are dropped from the windowed counts.
Watch `eventTime.watermark` in the progress logs to build your "event 15 min late" example.

## Part 5 (production)
```bash
./submit.sh spark/part5_pipeline.py silver,tumbling          # Silver + Delta Gold
./submit.sh spark/part5_pipeline.py sliding                  # console (or session)
./submit.sh spark/part5_gold_check.py                        # batch read + DESCRIBE HISTORY + duplicate proof
```
Restart proof: stop the Spark job (Ctrl-C), keep the producer 2 min, run part5 again, then
```bash
docker exec mc mc ls --recursive local/lake/checkpoints/gold_kpi_10min/offsets
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group urgencenet-tumbling
```
Note: Structured Streaming does **not** commit offsets to Kafka; the checkpoint is the source of truth, so
`--describe` shows the group without (or with stale) committed offsets – explain this in the report.
Count before/after restart with `part5_gold_check.py` (`SILVER ... duplicates=0`).

## Part 6 (graphs)
```bash
./submit.sh spark/part6_graphframes.py              # builds graph, exports Parquet, motifs, degrees, anomalies
# build & run GraphX (needs sbt + JDK 11/17):
(cd graphx && sbt package)
./submit.sh --class GraphXAnalysis graphx/target/scala-2.12/urgencenet-graphx_2.12-0.1.jar
# visuals + comparison table (host):
pip install -r viz/requirements.txt && python viz/part6_viz.py GHT-Atlantique
```
Outputs: `lake/gold/graph_export/{vertices,edges}`, `lake/gold/graph_analysis/{facility_metrics_graphframes,
graphx_metrics,anomalies}` (partitioned by `hospital_group`) and `motifs`.
Thresholds are constants at the top of `part6_graphframes.py`.
Design notes: vertex ids are prefixed (`P-`, `F-`, `D-<group>-<dept>`); departments are per group; GraphX
works on the intra-group weighted graph (same sub-graph as the GraphFrames degrees used for comparison);
GraphX's built-in `pageRank` ignores edge weights, so a weighted variant is also implemented.

## Notes / known limits
- Notebooks: the `jupyter` container is optional; its Python version may differ from the Spark image
  (PySpark refuses mixed driver/worker minor versions). `submit.sh` avoids the issue.
- Run `mc ls --recursive local/lake/` via `docker exec mc mc ls --recursive local/lake/` for the required screenshot.
- `kafka-consumer-groups.sh` lives in `/opt/kafka/bin/` in the `kafka` container.
