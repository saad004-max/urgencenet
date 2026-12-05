"""Batch read of the Delta Gold table + proofs (history, counts, duplicates in Silver)."""
from pyspark.sql import functions as F
from common import get_spark, BASE
spark = get_spark("urgencenet-part5-check")
gold = spark.read.format("delta").load(f"{BASE}/gold/kpi_facility_10min")
print("Gold rows:", gold.count()); gold.orderBy(F.desc("window_start")).show(10, False)
spark.sql(f"DESCRIBE HISTORY delta.`{BASE}/gold/kpi_facility_10min`").select(
    "version", "timestamp", "operation", "operationMetrics").show(20, False)
s = spark.read.parquet(f"{BASE}/silver/urgences_clean")
total, distinct = s.count(), s.select("visit_id", "status").distinct().count()
print(f"SILVER total={total} distinct(visit_id,status)={distinct} duplicates={total - distinct}")
print("Gold total passages:", gold.agg(F.sum("nb_passages")).first()[0])
spark.stop()
