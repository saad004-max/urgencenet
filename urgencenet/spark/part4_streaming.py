"""Part 4 - Structured Streaming from Kafka.
Usage: ./submit.sh spark/part4_streaming.py [raw,bronze,counts,watermark]"""
import sys
from pyspark.sql import functions as F
from common import get_spark, BASE, KAFKA, EVENT_SCHEMA

which = (sys.argv[1] if len(sys.argv) > 1 else "raw,bronze,counts,watermark").split(",")
spark = get_spark("urgencenet-part4-streaming")
spark.sparkContext.setLogLevel("WARN")

src = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA)
       .option("subscribe", "urgences").option("startingOffsets", "latest")
       .option("failOnDataLoss", "false").load())
raw = src.select(F.col("value").cast("string").alias("value"))
ev = raw.select(F.from_json("value", EVENT_SCHEMA).alias("e")).select("e.*")
TRG = {"processingTime": "5 seconds"}

if "raw" in which:      # 3. raw flow on console (append)
    ev.writeStream.format("console").outputMode("append").option("truncate", False).option("numRows", 10).trigger(**TRG).start()
if "bronze" in which:   # 4. raw JSON -> Bronze (dedicated checkpoint)
    (raw.writeStream.format("text").option("path", f"{BASE}/bronze/urgences_raw")
        .option("checkpointLocation", f"{BASE}/checkpoints/bronze_raw").outputMode("append").trigger(processingTime="10 seconds").start())
if "counts" in which:   # 5. passages per city and priority (TRIAGED), complete mode
    (ev.filter("status='TRIAGED'").groupBy("city", "priority").count().orderBy("city", "priority")
       .writeStream.format("console").outputMode("complete").trigger(**TRG).start())
if "watermark" in which:  # 6. watermark 10 min, 10-min windows, update mode
    (ev.withWatermark("event_time", "10 minutes").groupBy(F.window("event_time", "10 minutes"), "city").count()
       .writeStream.format("console").outputMode("update").option("truncate", False).trigger(**TRG).start())

spark.streams.awaitAnyTermination()
