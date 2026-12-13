"""Part 3 - Spark SQL / DataFrames."""
import time
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from common import get_spark, BASE, EVENT_SCHEMA, FACILITY_SCHEMA

spark = get_spark("urgencenet-part3-sql")
T = {}
def timed(name, fn):
    t = time.time(); r = fn(); T[name] = round(time.time() - t, 2); return r

hist = spark.read.schema(EVENT_SCHEMA).json(f"{BASE}/bronze/history/urgences_history.jsonl")
fac = spark.read.schema(FACILITY_SCHEMA).json(f"{BASE}/bronze/reference/facilities.json")
care = hist.filter("status = 'CARE_STARTED'")

# 2. DataFrame API vs SQL
df_res = care.groupBy("city").agg(F.count("*").alias("nb_prises_en_charge"), F.round(F.avg("wait_minutes"), 2).alias("attente_moy"))
timed("dataframe_api", lambda: df_res.orderBy("city").show())
hist.createOrReplaceTempView("events")
timed("sql", lambda: spark.sql("""SELECT city, COUNT(*) AS nb_prises_en_charge, ROUND(AVG(wait_minutes),2) AS attente_moy
                                  FROM events WHERE status='CARE_STARTED' GROUP BY city ORDER BY city""").show())

# 3. Join with reference
facs = fac.select("facility_id", F.col("type").alias("facility_type"), "hospital_group")
joined = care.join(facs, "facility_id")
joined.groupBy("facility_type", "city").agg(F.count("*").alias("nb_prises_en_charge"),
                                             F.round(F.avg("wait_minutes"), 2).alias("attente_moy")).orderBy("city", "facility_type").show(40)

# 4. UDF vs native expression
@F.udf(StringType())
def wait_band(w):
    if w is None: return None
    return "court" if w < 15 else ("moyen" if w <= 45 else "long")
native = lambda c: F.when(c < 15, "court").when(c <= 45, "moyen").when(c > 45, "long")
timed("udf", lambda: care.withColumn("band", wait_band("wait_minutes")).groupBy("band").count().collect())
timed("native_when", lambda: care.withColumn("band", native(F.col("wait_minutes"))).groupBy("band").count().collect())

# 6. Deduplication (done before the self-join so it is consistent)
n_before = hist.count()
clean = hist.dropDuplicates(["visit_id", "status"])
n_after = clean.count()
print(f"Events before dedup: {n_before} | after: {n_after} | removed: {n_before - n_after}")

# 5. Self-join ARRIVED / CARE_STARTED
a = clean.filter("status='ARRIVED'").select("visit_id", F.col("event_time").alias("t_arr"))
c = clean.filter("status='CARE_STARTED'").select("visit_id", "wait_minutes", F.col("event_time").alias("t_care"))
chk = (a.join(c, "visit_id")
        .withColumn("wait_calc", (F.unix_timestamp("t_care") - F.unix_timestamp("t_arr")) / 60)
        .withColumn("ok", F.abs(F.col("wait_calc") - F.col("wait_minutes")) <= 1))
chk.agg(F.count("*").alias("pairs"), F.sum(F.col("ok").cast("int")).alias("coherent")).show()
# Incoherent rows: typically a wait >= 1 h typed by hand as "hhmm" (1 h 15 -> 115 instead of 75)
bad = (chk.filter(~F.col("ok"))
       .withColumn("typo_hhmm", (F.col("wait_minutes") >= 100) & (F.col("wait_minutes") % 100 < 60) &
                   (F.abs(F.floor(F.col("wait_minutes") / 100) * 60 + F.col("wait_minutes") % 100 - F.col("wait_calc")) <= 1)))
print("Incoherent wait_minutes, by cause (typo_hhmm = saisie 'hhmm'):")
bad.groupBy("typo_hhmm").count().show()
bad.select("visit_id", "wait_minutes", F.round("wait_calc", 1).alias("wait_recalculee"), "typo_hhmm").show(8)
print("Late events keep their original event_time, so they do NOT explain mismatches; they only arrive late in the file/stream.")

# Visits triaged but never taken in charge (patients who left without being seen)
tri_v = clean.filter("status='TRIAGED'").select("visit_id").distinct()
care_v = clean.filter("status='CARE_STARTED'").select("visit_id").distinct()
print("Visits triaged but never CARE_STARTED (left without care):", tri_v.join(care_v, "visit_id", "left_anti").count())

# Silver batch
clean.write.mode("overwrite").partitionBy("city").parquet(f"{BASE}/silver/urgences_history")

# 7. explain(True)
joined.explain(True)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
print("---- broadcast disabled -> SortMergeJoin ----")
care.join(facs, "facility_id").explain()
print("TIMINGS (s):", T)
spark.stop()
