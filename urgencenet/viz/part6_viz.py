"""Runs on the HOST: reads Parquet from MinIO, compares GraphX vs GraphFrames, draws a sub-graph.
   pip install -r viz/requirements.txt ; python viz/part6_viz.py [GHT-Atlantique]"""
import sys
import pandas as pd, networkx as nx, matplotlib.pyplot as plt
S3 = dict(key="minioadmin", secret="minioadmin123", client_kwargs={"endpoint_url": "http://localhost:9000"})
rd = lambda p: pd.read_parquet(f"s3://lake/{p}", storage_options=S3)
group = sys.argv[1] if len(sys.argv) > 1 else "GHT-Atlantique"

gf = rd("gold/graph_analysis/facility_metrics_graphframes")
gx = rd("gold/graph_analysis/graphx_metrics")
m = gf.merge(gx.drop(columns=["hospital_group"]), on="id", how="left", suffixes=("_gf", "_gx"))
cols = ["id", "name", "hospital_group", "in_deg_all", "out_deg_all", "in_deg_gf", "out_deg_gf",
        "in_deg_gx", "out_deg_gx", "pagerank_weighted", "component_gx"]
m = m.rename(columns={"in_deg": "in_deg_gf", "out_deg": "out_deg_gf", "component_gx": "component_gx"})
m["degrees_match"] = (m.in_deg_gf == m.in_deg_gx) & (m.out_deg_gf == m.out_deg_gx)
print("Degree agreement GraphX vs GraphFrames (intra-group graph):", m.degrees_match.mean())
print(m[[c for c in m.columns if c in cols or c == "degrees_match"]].sort_values("pagerank_weighted", ascending=False).head(15).to_string())
m.to_csv("report/facility_metrics.csv", index=False)

e = rd("gold/graph_export/edges"); e = e[e.relationship == "TRANSFERRED_TO"]
ids = set(m[m.hospital_group == group].id)
w = e[e.src.isin(ids) & e.dst.isin(ids)].groupby(["src", "dst"]).size().reset_index(name="w")
G = nx.DiGraph(); G.add_nodes_from(ids)
for r in w.itertuples(): G.add_edge(r.src, r.dst, weight=r.w)
pr = m.set_index("id").pagerank_weighted.to_dict()
pos = nx.spring_layout(G, seed=1, k=1.2)
plt.figure(figsize=(10, 8))
nx.draw_networkx_nodes(G, pos, node_size=[300 + 6000 * pr.get(n, 0) for n in G], node_color="#4C78A8")
nx.draw_networkx_labels(G, pos, font_size=7, font_color="white")
nx.draw_networkx_edges(G, pos, width=[0.3 + d["weight"] / 8 for *_, d in G.edges(data=True)], alpha=.5, arrows=True)
plt.title(f"Transfers inside {group} (node size = weighted PageRank, edge width = #transfers)"); plt.axis("off")
plt.savefig(f"report/subgraph_{group}.png", dpi=150, bbox_inches="tight"); print("saved report/subgraph_*.png")
