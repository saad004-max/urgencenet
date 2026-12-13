"""Part 2 - SparkCore / RDD on urgences_history.jsonl (raw data, duplicates NOT removed)."""
import json, sys, time
from operator import add
from common import get_spark, BASE

spark = get_spark("urgencenet-part2-rdd")
sc = spark.sparkContext
t0 = time.time()

ev = sc.textFile(f"{BASE}/bronze/history/urgences_history.jsonl").map(json.loads)          # transformation
care = ev.filter(lambda e: e["status"] == "CARE_STARTED" and e["wait_minutes"] is not None).cache()

by_city = care.map(lambda e: (e["city"], 1)).reduceByKey(add)
avg_wait = (care.map(lambda e: (e["city"], e["wait_minutes"]))
            .aggregateByKey((0, 0), lambda a, v: (a[0] + v, a[1] + 1), lambda a, b: (a[0] + b[0], a[1] + b[1]))
            .mapValues(lambda s: round(s[0] / s[1], 2)))
by_prio = ev.filter(lambda e: e["status"] == "TRIAGED").map(lambda e: (e["priority"], 1)).reduceByKey(add).sortByKey()
top5 = care.map(lambda e: (e["facility_id"], 1)).reduceByKey(add).takeOrdered(5, key=lambda kv: -kv[1])  # action

print("\n== Prises en charge par ville ==");        [print(r) for r in sorted(by_city.collect())]   # actions
print("\n== Delai d'attente moyen par ville ==");   [print(r) for r in sorted(avg_wait.collect())]
print("\n== Passages par priorite (TRIAGED) ==");   [print(r) for r in by_prio.collect()]
print("\n== Top 5 etablissements ==");              [print(r) for r in top5]
print("\n== Lineage (avg_wait) ==\n", avg_wait.toDebugString().decode())
print(f"\nRDD total time: {time.time() - t0:.2f}s")
wait = int(sys.argv[1]) if len(sys.argv) > 1 else 60
print(f"Keeping the app alive {wait}s: open the Spark UI (http://localhost:4040) to capture the DAG / stages.")
time.sleep(wait)
spark.stop()
