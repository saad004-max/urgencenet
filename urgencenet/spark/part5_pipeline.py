"""Part 5 - Production pipeline: dedup + enrich + Silver + windows + Delta Gold.
Usage: ./submit.sh spark/part5_pipeline.py [silver,tumbling,sliding,session]   (default: silver,tumbling)"""
import sys
from pyspark.sql import functions as F
from common import get_spark, BASE, KAFKA, EVENT_SCHEMA, FACILITY_SCHEMA

which = (sys.argv[1] if len(sys.argv) > 1 else "silver,tumbling").split(",")
spark = get_spark("urgencenet-part5-pipeline")
spark.sparkContext.setLogLevel("WARN")
# chained stateful operators (dedup -> window agg) in append mode
spark.conf.set("spark.sql.streaming.statefulOperator.checkCorrectness.enabled", "false")

def read_kafka(group):
    return (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA)
            .option("subscribe", "urgences").option("startingOffsets", "earliest")
            .option("kafka.group.id", group).option("failOnDataLoss", "false").load())

def pipeline(group):
    ev = (read_kafka(group).select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e")).select("e.*"))
    # 1. watermark + dedup. dropDuplicatesWithinWatermark (Spark 3.5) keys on (visit_id,status)
    #    even if duplicates carry different event_time, and expires state with the watermark.
    clean = ev.withWatermark("event_time", "10 minutes").dropDuplicatesWithinWatermark(["visit_id", "status"])
    fac = (spark.read.schema(FACILITY_SCHEMA).json(f"{BASE}/bronze/reference/facilities.json")
           .select("facility_id", "hospital_group", F.col("type").alias("facility_type"), "beds"))
    w = F.col("wait_minutes")
    return (clean.join(F.broadcast(fac), "facility_id", "left")                          # 2. stream-static join
            .withColumn("wait_band", F.when(w < 15, "court").when(w <= 45, "moyen").when(w > 45, "long"))
            .withColumn("date", F.to_date("event_time")))

def start(df, name, fmt, mode="append", trigger="30 seconds", **opts):
    wr = df.writeStream.format(fmt).outputMode(mode).trigger(processingTime=trigger) \
        .option("checkpointLocation", f"{BASE}/checkpoints/{name}")
    for k, v in opts.items(): wr = wr.option(k, v)
    return wr

if "silver" in which:   # 3. Silver sink
    start(pipeline("urgencenet-silver"), "silver_clean", "parquet", path=f"{BASE}/silver/urgences_clean").partitionBy("city", "date").start()

if "tumbling" in which:  # 4a. tumbling 10 min -> Delta Gold
    tum = (pipeline("urgencenet-tumbling")
           .groupBy(F.window("event_time", "10 minutes").alias("w"), "facility_id", "city", "hospital_group")
           .agg(F.count(F.when(F.col("status") == "ARRIVED", 1)).alias("nb_passages"),
                F.round(F.avg(F.when(F.col("status") == "CARE_STARTED", F.col("wait_minutes"))), 2).alias("attente_moy"))
           .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                   "facility_id", "city", "hospital_group", "nb_passages", "attente_moy"))
    start(tum, "gold_kpi_10min", "delta", path=f"{BASE}/gold/kpi_facility_10min").start()   # 5. Gold

if "sliding" in which:   # 4b. sliding 10 min / 5 min : share of priority 1-2 among TRIAGED
    sl = (pipeline("urgencenet-sliding").filter("status='TRIAGED'")
          .groupBy(F.window("event_time", "10 minutes", "5 minutes").alias("w"), "facility_id", "city", "hospital_group")
          .agg(F.round(F.avg((F.col("priority") <= 2).cast("int")), 3).alias("taux_prioritaires"), F.count("*").alias("nb_triages")))
    start(sl, "sliding_priority", "console", mode="update", trigger="15 seconds", truncate=False).start()

if "session" in which:   # 4c. session window per triage desk, 5 min inactivity
    se = (pipeline("urgencenet-session").filter("status='TRIAGED' AND desk_id IS NOT NULL")
          .groupBy(F.session_window("event_time", "5 minutes").alias("s"), "desk_id")
          .agg(F.min("event_time").alias("debut"), F.max("event_time").alias("fin"), F.count("*").alias("nb_triages"))
          .withColumn("duree_s", F.unix_timestamp("fin") - F.unix_timestamp("debut")))
    start(se, "session_desk", "console", trigger="15 seconds", truncate=False).start()

spark.streams.awaitAnyTermination()
