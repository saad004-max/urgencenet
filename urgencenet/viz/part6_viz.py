"""Runs on the HOST: reads Parquet from MinIO, draws a sub-graph, builds the metrics table.
   python viz/part6_viz.py [GHT-Atlantique | GHT-Nord | GHT-Sud]"""
import sys
import pandas as pd, networkx as nx, matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

S3 = dict(key="minioadmin", secret="minioadmin123", client_kwargs={"endpoint_url": "http://localhost:9000"})
rd = lambda p: pd.read_parquet(f"s3://lake/{p}", storage_options=S3)
group = sys.argv[1] if len(sys.argv) > 1 else "GHT-Atlantique"

gf = rd("gold/graph_analysis/facility_metrics_graphframes")
gf["hospital_group"] = gf["hospital_group"].astype(str)
gf = gf.rename(columns={"in_deg": "in_deg_gf", "out_deg": "out_deg_gf", "component": "component_gf"})
try:
    gx = rd("gold/graph_analysis/graphx_metrics").drop(columns=["hospital_group"])
    gx = gx.rename(columns={"in_deg": "in_deg_gx", "out_deg": "out_deg_gx", "component": "component_gx"})
    m = gf.merge(gx, on="id", how="left")
    m["degrees_match"] = (m.in_deg_gf == m.in_deg_gx) & (m.out_deg_gf == m.out_deg_gx)
    print("GraphX vs GraphFrames degree agreement:", round(m.degrees_match.mean(), 3))
    size_col = "pagerank_weighted"
except Exception as ex:
    print("GraphX metrics not found -> using GraphFrames data only (", type(ex).__name__, ")")
    m = gf.copy()
    m["pagerank_weighted"] = (m.in_deg_all + m.out_deg_all) / (m.in_deg_all + m.out_deg_all).sum()  # fallback size
    size_col = "pagerank_weighted"

print(m.sort_values(size_col, ascending=False).head(15).to_string())
m.to_csv("report/facility_metrics.csv", index=False)

e = rd("gold/graph_export/edges")
e = e[e.relationship == "TRANSFERRED_TO"]
ids = set(m[m.hospital_group == group].id)
w = e[e.src.isin(ids) & e.dst.isin(ids)].groupby(["src", "dst"]).size().reset_index(name="w")
G = nx.DiGraph(); G.add_nodes_from(ids)
for r in w.itertuples(): G.add_edge(r.src, r.dst, weight=r.w)
size = m.set_index("id")[size_col].to_dict()
pos = nx.spring_layout(G, seed=1, k=1.2)
plt.figure(figsize=(10, 8))
nx.draw_networkx_nodes(G, pos, node_size=[300 + 6000 * size.get(n, 0) for n in G], node_color="#4C78A8")
nx.draw_networkx_labels(G, pos, font_size=7, font_color="white")
nx.draw_networkx_edges(G, pos, width=[0.3 + d["weight"] / 8 for *_, d in G.edges(data=True)], alpha=.5, arrows=True)
plt.title(f"Transfers inside {group} (node size = importance, edge width = #transfers)"); plt.axis("off")
out = f"report/subgraph_{group}.png"
plt.savefig(out, dpi=150, bbox_inches="tight"); print("saved", out)