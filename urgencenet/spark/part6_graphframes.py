"""Part 6 - Graph construction + GraphFrames analysis (PySpark).
Run: ./submit.sh spark/part6_graphframes.py

Rules are tuned for the official producer.py, which plants: self-transfers, transfers to unknown facilities,
long transfer chains, A->B->A loops between two non-CHU facilities, a hub clinic, inter-group transfers to a
non-CHU, and a patient who visits many facilities. It also produces *legitimate* look-alikes (a patient sent
back to the origin facility after a CHU opinion) that a naive rule flags wrongly: these get their own INFO rules.
"""
import time
from graphframes import GraphFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from common import get_spark, BASE, FACILITY_SCHEMA

# ---- explicit, adjustable thresholds ----
MIN_TRANSFERS_PER_PATIENT = 4     # patient with >= 4 transfers
MAX_GAP_HOURS = 24                # a chain / loop must happen within 24 h for the same patient
RETURN_WINDOW_HOURS = 24          # a transfer B->A within 24 h after A->B is a "return to origin"
MIN_RECEIVED_FOR_SHARE = 10       # min. received transfers to evaluate the in-group share
MIN_IN_GROUP_SHARE = 0.75         # below -> facility fed too much from other groups (calibrated: see README)
TYPE_ZSCORE = 2.0                 # degree z-score *within the facility type* (a CHU is a hub by design)
MIN_DEGREE_FOR_HUB = 15           # ignore tiny degrees (avoids z-score noise)
NOMAD_MIN_FACILITIES = 4          # patient who walks into >= 4 distinct facilities ...
NOMAD_WINDOW_HOURS = 48           # ... within 48 h, without being transferred between them
NOMAD_MIN_VISITS = 8              # ... and at least 8 spontaneous visits over the period (4 facilities alone flags ~14 patients)

spark = get_spark("urgencenet-part6-graphframes")
spark.sparkContext.setLogLevel("WARN")
spark.sparkContext.setCheckpointDir(f"{BASE}/checkpoints/graphframes")
t0 = time.time()
C = F.col
NULLS = lambda t: F.lit(None).cast(t)
HOURS = lambda h: F.expr(f"INTERVAL {h} HOURS")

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
    return df.select(*sel, *[(C(k) if k in df.columns else v).alias(k) for k, v in cols.items()])
admitted = edges(ev.filter("status='ARRIVED'"), "patient_id", "facility_id", "ADMITTED_AT")
treated = edges(ev.filter("status='CARE_STARTED' AND department IS NOT NULL"), "patient_id", "dept_id", "TREATED_IN")
has_dep = edges(ev.select("facility_id", "dept_id").distinct(), "facility_id", "dept_id", "HAS_DEPARTMENT")
transfers = edges(ev.filter("status='TRANSFERRED' AND transfer_to IS NOT NULL"), "facility_id", "transfer_to", "TRANSFERRED_TO")
all_edges = admitted.unionByName(treated).unionByName(has_dep).unionByName(transfers)

# export for GraphX (raw edges: data-quality problems are kept on purpose and reported below)
vertices.write.mode("overwrite").parquet(f"{BASE}/gold/graph_export/vertices")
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
fs = fv.select(C("id").alias("src"), C("hospital_group").alias("src_group"), C("facility_type").alias("src_type"))
fd = fv.select(C("id").alias("dst"), C("hospital_group").alias("dst_group"), C("facility_type").alias("dst_type"))
trj_all = tr.join(fs, "src", "left").join(fd, "dst", "left")

# data consistency: reported as errors, then EXCLUDED from the analysis graph
unknown = trj_all.filter("dst_group IS NULL OR src_group IS NULL")
selft = trj_all.filter("src = dst")
print("== Data consistency ==")
print("transfers to a non-existent facility:", unknown.count())
unknown.select("visit_id", "patient_id", "src", "dst").show(10, False)
print("transfers facility -> itself        :", selft.count())
selft.select("visit_id", "patient_id", "src", "dst").show(10, False)
trj = trj_all.filter("dst_group IS NOT NULL AND src_group IS NOT NULL AND src != dst").cache()
tr_ok = trj.select("src", "dst", "relationship", "visit_id", "patient_id", "event_time")

cross = trj.filter(C("src_group") != C("dst_group"))
print("== Inter-group transfers (allowed only toward a CHU) ==")
cross.groupBy("src_group", "dst_group", "dst_type").count().orderBy("src_group", "dst_group").show()
violations = cross.filter(C("dst_type") != "CHU")
# A "violation" that is a return to the origin facility right after A->CHU is legitimate -> tagged
prev = tr_ok.select(C("src").alias("p_src"), C("dst").alias("p_dst"), C("patient_id").alias("p_patient"), C("event_time").alias("p_time"))
viol = (violations.join(prev, (C("patient_id") == C("p_patient")) & (C("src") == C("p_dst")) & (C("dst") == C("p_src"))
                        & (C("p_time") < C("event_time")) & (C("event_time") <= C("p_time") + HOURS(RETURN_WINDOW_HOURS)), "left")
        .groupBy("visit_id", "patient_id", "src", "dst", "src_group", "dst_type")
        .agg(F.max(F.when(C("p_time").isNotNull(), 1).otherwise(0)).alias("is_return")))
print("cross-group transfers to a non-CHU: total / returns to origin (legit) / real violations:",
      viol.count(), viol.filter("is_return=1").count(), viol.filter("is_return=0").count())
viol.groupBy("src", "dst", "is_return").count().orderBy(C("count").desc()).show(10)

# ---------- 3. motifs (facility -> facility multigraph, clean transfers only) ----------
gt = GraphFrame(fv, tr_ok)
chains = (gt.find("(a)-[e1]->(b); (b)-[e2]->(c)")
            .filter(f"e1.patient_id = e2.patient_id AND e1.event_time < e2.event_time AND a.id != c.id "
                    f"AND e2.event_time <= e1.event_time + INTERVAL {MAX_GAP_HOURS} HOURS"))
loops = (gt.find("(a)-[e1]->(b); (b)-[e2]->(a)")
           .filter(f"e1.patient_id = e2.patient_id AND e1.event_time < e2.event_time "
                   f"AND e2.event_time <= e1.event_time + INTERVAL {MAX_GAP_HOURS} HOURS"))
ga = GraphFrame(vertices, all_edges.filter("relationship='ADMITTED_AT'"))
multi = (ga.find("(p)-[e1]->(f1); (p)-[e2]->(f2)").filter("f1.id < f2.id AND e1.visit_id != e2.visit_id")
           .select(C("p.id").alias("patient_id")).distinct())
n_chains, n_loops, n_multi = chains.count(), loops.count(), multi.count()
print(f"chains A->B->C (same patient): {n_chains} | loops A->B->A (same patient): {n_loops} | "
      f"patients admitted in >1 facility: {n_multi}")
chains.select(C("a.id").alias("A"), C("b.id").alias("B"), C("c.id").alias("C"), C("e1.patient_id").alias("patient")).show(10)

# ---------- degrees ----------
in_all = gt.inDegrees.withColumnRenamed("inDegree", "in_deg_all")
out_all = gt.outDegrees.withColumnRenamed("outDegree", "out_deg_all")
deg = (fv.select("id", "hospital_group", "facility_type", C("label").alias("name"))
         .join(in_all, "id", "left").join(out_all, "id", "left").na.fill(0))
wt = Window.partitionBy("facility_type")
for c in ("in_deg_all", "out_deg_all"):   # z-score inside the facility type: a CHU is expected to be a hub
    deg = deg.withColumn(c.replace("_deg_all", "_z"), F.coalesce((C(c) - F.mean(c).over(wt)) / F.stddev(c).over(wt), F.lit(0.0)))
print("== Highest in-degrees (with z-score inside facility type) ==")
deg.orderBy(C("in_deg_all").desc()).select("id", "name", "hospital_group", "facility_type", "in_deg_all", "out_deg_all",
                                           F.round("in_z", 2).alias("in_z"), F.round("out_z", 2).alias("out_z")).show(12, False)

# ---------- intra-group weighted graph (same sub-graph as GraphX) + components ----------
agg = trj.filter(C("src_group") == C("dst_group")).groupBy("src", "dst").agg(F.count("*").alias("weight"))
gi = GraphFrame(fv, agg)
ind = gi.inDegrees.withColumnRenamed("inDegree", "in_deg")
outd = gi.outDegrees.withColumnRenamed("outDegree", "out_deg")
cc = gi.connectedComponents().select("id", C("component").cast("string").alias("component"))
metrics = (deg.join(ind, "id", "left").join(outd, "id", "left").join(cc, "id", "left").na.fill(0, ["in_deg", "out_deg"]))
metrics.write.mode("overwrite").partitionBy("hospital_group").parquet(f"{BASE}/gold/graph_analysis/facility_metrics_graphframes")

# ---------- 6. anomalies ----------
per_patient = tr_ok.groupBy("patient_id").agg(F.count("*").alias("n")).join(
    pv.select(C("id").alias("patient_id"), "hospital_group"), "patient_id", "left")
print("== Distribution of transfers per patient (threshold relevance) ==")
per_patient.groupBy("n").count().orderBy("n").show()
recv = (trj.groupBy("dst").agg(F.count("*").alias("received"),
                               F.sum((C("src_group") == C("dst_group")).cast("int")).alias("in_group"))
           .withColumn("share", C("in_group") / C("received")))
print("== In-group share of received transfers (lowest first, >= 5 received) ==")
recv.filter("received >= 5").orderBy("share").show(8)

# spontaneous arrivals = not the arrival that follows a transfer of the same patient to that facility
arr_ev = ev.filter("status='ARRIVED'").select("patient_id", "visit_id", "facility_id", C("event_time").alias("t"))
tr_in = tr_ok.select(C("patient_id").alias("tp"), C("dst").alias("t_dst"), C("event_time").alias("t_tr"))
spont = arr_ev.join(tr_in, (C("patient_id") == C("tp")) & (C("facility_id") == C("t_dst")) & (C("t") > C("t_tr"))
                    & (C("t") <= C("t_tr") + HOURS(6)), "left_anti").cache()
s1 = spont.select(C("patient_id").alias("p"), C("t").alias("t1"), C("visit_id").alias("v1"))
s2 = spont.select(C("patient_id").alias("p2"), C("t").alias("t2"), C("facility_id").alias("f2"))
nomad = (s1.join(s2, (C("p") == C("p2")) & (C("t2") >= C("t1")) & (C("t2") <= C("t1") + HOURS(NOMAD_WINDOW_HOURS)))
           .groupBy("p", "v1").agg(F.countDistinct("f2").alias("n_fac"), F.count("*").alias("n_visits"))
           .filter(C("n_fac") >= NOMAD_MIN_FACILITIES)
           .groupBy("p").agg(F.max("n_fac").alias("n_fac"), F.max("n_visits").alias("n_visits"))
           .join(spont.groupBy(C("patient_id").alias("p")).agg(F.count("*").alias("n_total")), "p")
           .filter(C("n_total") >= NOMAD_MIN_VISITS)
           .join(pv.select(C("id").alias("p"), "hospital_group"), "p", "left"))

loop_rows = (loops.select(C("a.id").alias("a"), C("b.id").alias("b"), C("a.facility_type").alias("a_type"),
                          C("b.facility_type").alias("b_type"), C("a.hospital_group").alias("hospital_group"),
                          C("e1.patient_id").alias("p"))
             .withColumn("via_chu", (C("a_type") == "CHU") | (C("b_type") == "CHU")))

def an(df, rule, severity, ent, grp, detail):
    return df.select(F.lit(rule).alias("rule"), F.lit(severity).alias("severity"), ent.alias("entity_id"),
                     grp.alias("hospital_group"), detail.alias("detail"))
S = F.lit
anomalies = (
    an(unknown, "DATA_UNKNOWN_FACILITY", "ERREUR", C("dst"), C("src_group"),
       F.concat(S("visit "), C("visit_id"), S(": "), C("src"), S(" -> "), C("dst"), S(" (absent du referentiel)")))
    .unionByName(an(selft, "DATA_SELF_TRANSFER", "ERREUR", C("src"), C("src_group"),
                    F.concat(S("visit "), C("visit_id"), S(": "), C("src"), S(" -> "), C("dst"))))
    .unionByName(an(per_patient.filter(C("n") >= MIN_TRANSFERS_PER_PATIENT), "PATIENT_MANY_TRANSFERS", "ALERTE",
                    C("patient_id"), C("hospital_group"), F.concat(C("n").cast("string"), S(" transfers"))))
    .unionByName(an(loop_rows.filter(~C("via_chu")), "LOOP_A_B_A", "ALERTE", C("a"), C("hospital_group"),
                    F.concat(C("p"), S(": "), C("a"), S("->"), C("b"), S("->"), C("a"), S(" (aucun CHU impliqué)"))))
    .unionByName(an(loop_rows.filter(C("via_chu")), "LOOP_VIA_CHU", "INFO", C("a"), C("hospital_group"),
                    F.concat(C("p"), S(": "), C("a"), S("->"), C("b"), S("->"), C("a"), S(" (retour après avis CHU, probablement légitime)"))))
    .unionByName(an(viol.filter("is_return=0"), "CROSS_GROUP_NOT_CHU", "ALERTE", C("dst"), C("src_group"),
                    F.concat(C("src"), S(" -> "), C("dst"), S(" ("), C("dst_type"), S(") visit "), C("visit_id"))))
    .unionByName(an(viol.filter("is_return=1"), "CROSS_GROUP_RETURN", "INFO", C("dst"), C("src_group"),
                    F.concat(C("src"), S(" -> "), C("dst"), S(" : retour vers l'établissement d'origine, visit "), C("visit_id"))))
    .unionByName(an(recv.filter((C("received") >= MIN_RECEIVED_FOR_SHARE) & (C("share") < MIN_IN_GROUP_SHARE)).join(
        fv.select(C("id").alias("dst"), "hospital_group"), "dst"), "LOW_IN_GROUP_SHARE", "ALERTE", C("dst"), C("hospital_group"),
        F.concat(S("part intra-groupe="), F.round("share", 2).cast("string"), S(" sur "), C("received").cast("string"), S(" reçus"))))
    .unionByName(an(deg.filter(((C("in_z") > TYPE_ZSCORE) & (C("in_deg_all") >= MIN_DEGREE_FOR_HUB)) |
                               ((C("out_z") > TYPE_ZSCORE) & (C("out_deg_all") >= MIN_DEGREE_FOR_HUB))),
                    "HIGH_DEGREE_FOR_TYPE", "ALERTE", C("id"), C("hospital_group"),
                    F.concat(S("in="), C("in_deg_all").cast("string"), S(" (z="), F.round("in_z", 1).cast("string"), S(") out="),
                             C("out_deg_all").cast("string"), S(" (z="), F.round("out_z", 1).cast("string"), S(") parmi les "),
                             C("facility_type"))))
    .unionByName(an(nomad, "NOMAD_PATIENT", "ALERTE", C("p"), C("hospital_group"),
                    F.concat(C("n_fac").cast("string"), S(f" établissements en {NOMAD_WINDOW_HOURS} h, "), C("n_total").cast("string"),
                             S(" passages spontanés au total, sans transfert entre eux"))))
)
anomalies.cache()
print("== Alerts by rule and severity ==")
anomalies.groupBy("rule", "severity").count().orderBy("severity", "rule").show(30, False)
print("== Alerts by group and rule ==")
anomalies.groupBy("hospital_group", "rule").count().orderBy("hospital_group", "rule").show(60)
anomalies.filter("severity != 'INFO'").orderBy("rule", "hospital_group").select("rule", "entity_id", "hospital_group", "detail").show(40, False)
anomalies.write.mode("overwrite").partitionBy("hospital_group").parquet(f"{BASE}/gold/graph_analysis/anomalies")

# ---------- 7. exports ----------
motif_summary = spark.createDataFrame([("chains_A_B_C", n_chains), ("loops_A_B_A", n_loops),
                                       ("patients_multi_facility", n_multi)], ["motif", "count"])
motif_summary.write.mode("overwrite").parquet(f"{BASE}/gold/graph_analysis/motifs")
print(f"GraphFrames total time: {time.time() - t0:.1f}s")
spark.stop()
