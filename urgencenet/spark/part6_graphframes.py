"""Part 6 - Graph construction + GraphFrames analysis (PySpark).
Run: ./submit.sh spark/part6_graphframes.py"""
import time
from graphframes import GraphFrame
from pyspark.sql import functions as F
from common import get_spark, BASE, FACILITY_SCHEMA

# ---- explicit, adjustable thresholds ----
MIN_TRANSFERS_PER_PATIENT = 4     # patient with >= 4 transfers
MIN_RECEIVED_FOR_SHARE = 20       # min. received transfers to evaluate the in-group share
MIN_IN_GROUP_SHARE = 0.50         # below -> unusual (facility mostly fed from other groups)
MAX_GAP_HOURS = 24                # a chain / loop must happen within 24 h for the same patient
DEGREE_SIGMA = 2.0                # degree > mean + 2*std -> "very high"

spark = get_spark("urgencenet-part6-graphframes")
spark.sparkContext.setLogLevel("WARN")
spark.sparkContext.setCheckpointDir(f"{BASE}/checkpoints/graphframes")
t0 = time.time()
C = F.col
NULLS = lambda t: F.lit(None).cast(t)

hist = spark.read.parquet(f"{BASE}/silver/urgences_history")
fac = spark.read.schema(FACILITY_SCHEMA).json(f"{BASE}/bronze/reference/facilities.json")
ev = hist.drop("city").join(fac.select("facility_id", "hospital_group", C("type").alias("facility_type")), "facility_id", "left")
ev = ev.withColumn("dept_id", F.concat(F.lit("D-"), F.substring_index("hospital_group", "-", -1), F.lit("-"),
                                       F.regexp_replace("department", r"\s+", "_")))

# ---------- 1. vertices (ids prefixed P- / F- / D- : no collisions) ----------
fv = fac.select(C("facility_id").alias("id"), F.lit("FACILITY").alias("type"), "hospital_group",
                C("type").alias("facility_type"), C("name").alias("label"))
dv = ev.select(C("dept_id").alias("id"), F.lit("DEPARTMENT").alias("type"), "hospital_group",
               NULLS("string").alias("facility_type"), C("department").alias("label")).distinct()
pv = (ev.groupBy("patient_id").agg(F.min_by("hospital_group", "event_time").alias("hospital_group"))
        .select(C("patient_id").alias("id"), F.lit("PATIENT").alias("type"), "hospital_group",
                NULLS("string").alias("facility_type"), C("patient_id").alias("label")))
vertices = fv.unionByName(dv).unionByName(pv)

# ---------- edges ----------
def edges(df, src, dst, rel):
    cols = {"visit_id": NULLS("string"), "patient_id": NULLS("string"), "event_time": NULLS("timestamp")}
    sel = [C(src).alias("src"), C(dst).alias("dst"), F.lit(rel).alias("relationship")]
    return df.select(*sel, *[(C(k) if k in df.columns and k != "x" else v).alias(k) for k, v in cols.items()])
admitted = edges(ev.filter("status='ARRIVED'"), "patient_id", "facility_id", "ADMITTED_AT")
treated = edges(ev.filter("status='CARE_STARTED' AND department IS NOT NULL"), "patient_id", "dept_id", "TREATED_IN")
has_dep = edges(ev.select("facility_id", "dept_id").distinct(), "facility_id", "dept_id", "HAS_DEPARTMENT")
transfers = edges(ev.filter("status='TRANSFERRED' AND transfer_to IS NOT NULL"), "facility_id", "transfer_to", "TRANSFERRED_TO")
all_edges = admitted.unionByName(treated).unionByName(has_dep).unionByName(transfers)

vertices.write.mode("overwrite").parquet(f"{BASE}/gold/graph_export/vertices")   # export for GraphX
all_edges.write.mode("overwrite").parquet(f"{BASE}/gold/graph_export/edges")
vertices = spark.read.parquet(f"{BASE}/gold/graph_export/vertices").cache()
all_edges = spark.read.parquet(f"{BASE}/gold/graph_export/edges").cache()

# ---------- 2. GraphFrame + checks ----------
g = GraphFrame(vertices, all_edges)
print("== Vertices by group/type =="); g.vertices.groupBy("hospital_group", "type").count().orderBy("hospital_group", "type").show()
print("== Edges by relationship =="); g.edges.groupBy("relationship").count().show()
print("== Edges by source group and relationship ==")
(g.edges.join(vertices.select(C("id").alias("src"), C("hospital_group").alias("src_group")), "src")
   .groupBy("src_group", "relationship").count().orderBy("src_group", "relationship").show())

tr = all_edges.filter("relationship='TRANSFERRED_TO'")
fs = fv.select(C("id").alias("src"), C("hospital_group").alias("src_group"))
fd = fv.select(C("id").alias("dst"), C("hospital_group").alias("dst_group"), C("facility_type").alias("dst_type"))
trj = tr.join(fs, "src", "left").join(fd, "dst", "left").cache()
print("== Data consistency ==")
print("transfers to a non-existent facility:", trj.filter("dst_group IS NULL OR src_group IS NULL").count())
print("transfers facility -> itself        :", tr.filter("src = dst").count())
cross = trj.filter(C("src_group") != C("dst_group"))
print("== Inter-group transfers (allowed only toward a CHU) ==")
cross.groupBy("src_group", "dst_group", "dst_type").count().orderBy("src_group", "dst_group").show()
violations = cross.filter(C("dst_type") != "CHU")
print("violations (cross-group, destination not a CHU):", violations.count())

# ---------- 3. motifs ----------
gt = GraphFrame(fv, tr)                                   # facility -> facility multigraph
chains = (gt.find("(a)-[e1]->(b); (b)-[e2]->(c)")
            .filter(f"e1.patient_id = e2.patient_id AND e1.event_time < e2.event_time AND a.id != c.id "
                    f"AND e2.event_time <= e1.event_time + INTERVAL {MAX_GAP_HOURS} HOURS"))
loops = (gt.find("(a)-[e1]->(b); (b)-[e2]->(a)")
           .filter(f"e1.patient_id = e2.patient_id AND e1.event_time < e2.event_time "
                    f"AND e2.event_time <= e1.event_time + INTERVAL {MAX_GAP_HOURS} HOURS"))
ga = GraphFrame(vertices, all_edges.filter("relationship='ADMITTED_AT'"))
multi = (ga.find("(p)-[e1]->(f1); (p)-[e2]->(f2)").filter("f1.id < f2.id AND e1.visit_id != e2.visit_id")
           .select(C("p.id").alias("patient_id")).distinct())
print(f"chains A->B->C (same patient): {chains.count()} | loops A->B->A (same patient): {loops.count()} | "
      f"patients admitted in >1 facility: {multi.count()}")
chains.select(C("a.id").alias("A"), C("b.id").alias("B"), C("c.id").alias("C"), C("e1.patient_id").alias("patient")).show(10)

in_all = gt.inDegrees.withColumnRenamed("inDegree", "in_deg_all")
out_all = gt.outDegrees.withColumnRenamed("outDegree", "out_deg_all")
deg = fv.select("id", "hospital_group", C("label").alias("name")).join(in_all, "id", "left").join(out_all, "id", "left").na.fill(0)
st = deg.agg(F.mean("in_deg_all").alias("mi"), F.stddev("in_deg_all").alias("si"),
             F.mean("out_deg_all").alias("mo"), F.stddev("out_deg_all").alias("so")).first()
thr_in, thr_out = st.mi + DEGREE_SIGMA * st.si, st.mo + DEGREE_SIGMA * st.so
print(f"degree thresholds: in > {thr_in:.1f}, out > {thr_out:.1f}")
deg.orderBy(C("in_deg_all").desc()).show(10, False)

# ---------- intra-group weighted graph (same sub-graph as GraphX) + components ----------
agg = trj.filter(C("src_group") == C("dst_group")).groupBy("src", "dst").agg(F.count("*").alias("weight"))
gi = GraphFrame(fv, agg)
ind = gi.inDegrees.withColumnRenamed("inDegree", "in_deg")
outd = gi.outDegrees.withColumnRenamed("outDegree", "out_deg")
cc = gi.connectedComponents().select("id", C("component").cast("string").alias("component"))
metrics = (deg.join(ind, "id", "left").join(outd, "id", "left").join(cc, "id", "left").na.fill(0, ["in_deg", "out_deg"]))
metrics.write.mode("overwrite").partitionBy("hospital_group").parquet(f"{BASE}/gold/graph_analysis/facility_metrics_graphframes")

# ---------- 6. anomalies ----------
per_patient = tr.groupBy("patient_id").agg(F.count("*").alias("n")).join(
    pv.select(C("id").alias("patient_id"), "hospital_group"), "patient_id", "left")
print("== Distribution of transfers per patient (threshold relevance) ==")
per_patient.groupBy("n").count().orderBy("n").show()
recv = (trj.groupBy("dst").agg(F.count("*").alias("received"),
                               F.sum((C("src_group") == C("dst_group")).cast("int")).alias("in_group"))
           .withColumn("share", C("in_group") / C("received")))

def an(df, rule, ent, grp, detail):
    return df.select(F.lit(rule).alias("rule"), ent.alias("entity_id"), grp.alias("hospital_group"), detail.alias("detail"))
anomalies = (
    an(per_patient.filter(C("n") >= MIN_TRANSFERS_PER_PATIENT), "PATIENT_MANY_TRANSFERS", C("patient_id"), C("hospital_group"),
       F.concat(C("n").cast("string"), F.lit(" transfers")))
    .unionByName(an(loops.select(C("a.id").alias("a"), C("b.id").alias("b"), C("e1.patient_id").alias("p")).join(
        fv.select(C("id").alias("a"), "hospital_group"), "a"), "LOOP_A_B_A", C("a"), C("hospital_group"),
        F.concat(C("p"), F.lit(": "), C("a"), F.lit("->"), C("b"), F.lit("->"), C("a"))))
    .unionByName(an(violations, "CROSS_GROUP_NOT_CHU", C("dst"), C("src_group"),
                    F.concat(C("src"), F.lit(" -> "), C("dst"), F.lit(" ("), C("dst_type"), F.lit(") visit "), C("visit_id"))))
    .unionByName(an(recv.filter((C("received") >= MIN_RECEIVED_FOR_SHARE) & (C("share") < MIN_IN_GROUP_SHARE)).join(
        fv.select(C("id").alias("dst"), "hospital_group"), "dst"), "LOW_IN_GROUP_SHARE", C("dst"), C("hospital_group"),
        F.concat(F.lit("in-group share="), F.round("share", 2).cast("string"))))
    .unionByName(an(deg.filter((C("in_deg_all") > thr_in) | (C("out_deg_all") > thr_out)), "HIGH_DEGREE", C("id"), C("hospital_group"),
                    F.concat(F.lit("in="), C("in_deg_all").cast("string"), F.lit(" out="), C("out_deg_all").cast("string"))))
)
anomalies.cache()
print("== Alerts by rule =="); anomalies.groupBy("hospital_group", "rule").count().orderBy("hospital_group", "rule").show(40)
anomalies.write.mode("overwrite").partitionBy("hospital_group").parquet(f"{BASE}/gold/graph_analysis/anomalies")

# ---------- 7. exports ----------
motif_summary = spark.createDataFrame([("chains_A_B_C", chains.count()), ("loops_A_B_A", loops.count()),
                                       ("patients_multi_facility", multi.count())], ["motif", "count"])
motif_summary.write.mode("overwrite").parquet(f"{BASE}/gold/graph_analysis/motifs")
print(f"GraphFrames total time: {time.time() - t0:.1f}s")
spark.stop()
