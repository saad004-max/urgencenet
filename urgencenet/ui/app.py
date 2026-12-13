"""UrgenceNet.ma - dashboard (Streamlit). Reads the MinIO data lake (Silver / Delta Gold / graph results).
   Run:  streamlit run ui/app.py        ->  http://localhost:8501
   Env:  LAKE_URI (default s3://lake), MINIO_ENDPOINT (default http://localhost:9000), MINIO_USER, MINIO_PASSWORD"""
import os
import numpy as np
import pandas as pd
import networkx as nx
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

st.set_page_config(page_title="UrgenceNet.ma", page_icon="🏥", layout="wide", initial_sidebar_state="expanded")

LAKE = os.getenv("LAKE_URI", "s3://lake").rstrip("/")
ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
KEY = os.getenv("MINIO_USER", "minioadmin")
SECRET = os.getenv("MINIO_PASSWORD", "minioadmin123")
IS_S3 = LAKE.startswith("s3://")
SRC_HIST, SRC_STREAM = "Historique (batch · Silver)", "Streaming (Silver clean)"
ALL = "Tous les groupes"
LAYERS = ["bronze/history", "bronze/reference", "bronze/urgences_raw", "silver/urgences_history", "silver/urgences_clean",
          "gold/kpi_facility_10min", "gold/graph_export", "gold/graph_analysis", "checkpoints"]

# ------------------------------------------------------------------ colour system
# Categorical slots in a fixed, CVD-validated order. Colour follows the entity, never its rank,
# so filters never repaint the series that remain.
SLOTS = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
CITY_ORDER = ["Casablanca", "Rabat", "Marrakech", "Tanger"]
TYPE_ORDER = ["CHU", "HOPITAL_REGIONAL", "CLINIQUE", "CENTRE_SANTE"]
TYPE_COLORS = dict(zip(TYPE_ORDER, ["#6a4ce2", "#ee7fac", "#008a17", "#ec4647"]))
TYPE_LABELS = {"CHU": "CHU", "HOPITAL_REGIONAL": "Hôpital régional", "CLINIQUE": "Clinique", "CENTRE_SANTE": "Centre de santé"}
GROUP_ORDER = ["GHT-Atlantique", "GHT-Nord", "GHT-Sud"]
# Priority is ordinal (P1 = most urgent = strongest step of one blue ramp); set after theme detection below.
# Wait bands are a state -> reserved status colours (always shown with their label).
BAND_COLORS = {"court (<15)": "#0aac23", "moyen (15-45)": "#fbb315", "long (>45)": "#dc3c3d"}


def is_dark():
    try:
        return st.context.theme.type == "dark"
    except Exception:
        return False


def palette(values, known):
    """Stable colour map: known entities keep their slot; unknown ones take the next free slot."""
    out = {v: SLOTS[i] for i, v in enumerate(known)}
    free = iter(SLOTS[len(known):])
    for v in sorted(set(values) - set(known)):
        out[v] = next(free, "#8c8c8c")
    return out


CSS = """
<style>
.block-container {padding-top: 3.4rem; padding-bottom: 3rem; max-width: 1500px;}
h1, h2, h3 {letter-spacing: -0.01em;}
.un-hero {display:flex; align-items:center; justify-content:space-between; gap:1.5rem; flex-wrap:wrap;
          padding:1.2rem 1.5rem; margin-bottom:1rem; border-radius:14px; color:#fff;
          background:linear-gradient(120deg,#0e3d7e 0%,#1b64be 55%,#257de0 100%);
          box-shadow:0 6px 24px rgba(14,61,126,.18);}
.un-hero h1 {color:#fff; font-size:1.65rem; margin:0; padding:0; font-weight:700;}
.un-hero p {margin:.2rem 0 0; opacity:.85; font-size:.92rem;}
.un-pills {display:flex; gap:.5rem; flex-wrap:wrap;}
.un-pill {background:rgba(255,255,255,.14); border:1px solid rgba(255,255,255,.25); border-radius:999px;
          padding:.28rem .75rem; font-size:.8rem; white-space:nowrap;}
.un-pill b {font-weight:600;}
.un-dot {display:inline-block; width:8px; height:8px; border-radius:50%; margin-right:.4rem; vertical-align:middle;}
div[data-testid="stMetric"] {border:1px solid rgba(128,128,128,.22); border-radius:12px; padding:.75rem 1rem;
                             background:rgba(128,128,128,.04);}
div[data-testid="stMetricLabel"] p {font-size:.8rem; opacity:.75;}
div[data-testid="stMetricValue"] {font-size:1.55rem; font-weight:650;}
.stTabs [data-baseweb="tab-list"] {gap:.25rem; border-bottom:1px solid rgba(128,128,128,.2);}
.stTabs [data-baseweb="tab"] {padding:.55rem 1rem; border-radius:8px 8px 0 0;}
.stTabs [aria-selected="true"] {background:rgba(37,125,224,.10);}
.un-section {font-size:1.02rem; font-weight:650; margin:1.1rem 0 .3rem; display:flex; align-items:center; gap:.5rem;}
.un-section span {font-size:.8rem; font-weight:400; opacity:.6;}
.un-empty {border:1px dashed rgba(128,128,128,.4); border-radius:12px; padding:2rem; text-align:center; opacity:.85;}
.un-empty .icon {font-size:2rem;}
.un-empty code {font-size:.85rem;}
section[data-testid="stSidebar"] .un-side-title {font-weight:700; font-size:1.05rem; margin-bottom:.2rem;}
.un-legend {font-size:.8rem; opacity:.8; margin-top:-.4rem;}
.un-legend i {display:inline-block; width:10px; height:10px; border-radius:3px; margin:0 .3rem 0 .8rem; vertical-align:-1px;}
</style>
"""
st.markdown(CSS, unsafe_allow_html=True)
DARK = is_dark()
MAP_STYLE = "carto-darkmatter" if DARK else "carto-positron"
_RAMP = ["#0e3d7e", "#1757ac", "#2370cd", "#519ced", "#84b9f3"]          # P1 -> P5 on light
PRIO_COLORS = dict(zip("12345", _RAMP if not DARK else ["#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#1b64be"]))
SEQ = (["#eef5fe", "#9dc8f7", "#338ced", "#1757ac", "#0e3d7e"] if not DARK
       else ["#16253a", "#0f4a96", "#1b64be", "#338ced", "#6aabf1"])


# ------------------------------------------------------------------ data access
def storage_options():
    return dict(key=KEY, secret=SECRET, client_kwargs={"endpoint_url": ENDPOINT}) if IS_S3 else None


@st.cache_data(ttl=20, show_spinner=False)
def read_parquet(rel):
    try:
        df = pd.read_parquet(f"{LAKE}/{rel}", storage_options=storage_options())
    except Exception:
        return None
    for c in df.columns:
        if isinstance(df[c].dtype, pd.CategoricalDtype):
            df[c] = df[c].astype(str)
    return df


@st.cache_data(ttl=300, show_spinner=False)
def read_facilities():
    try:
        return pd.read_json(f"{LAKE}/bronze/reference/facilities.json", lines=True, storage_options=storage_options())
    except Exception:
        return None


@st.cache_data(ttl=20, show_spinner="Chargement des événements…")
def load_events(source):
    df = read_parquet("silver/urgences_history" if source == SRC_HIST else "silver/urgences_clean")
    if df is None or df.empty:
        return None
    df = df.copy()
    df["event_time"] = pd.to_datetime(df["event_time"], utc=True)
    fac = read_facilities()
    if fac is not None:
        f = fac.rename(columns={"type": "facility_type", "name": "facility_name"})[
            ["facility_id", "facility_name", "hospital_group", "facility_type", "beds", "latitude", "longitude"]]
        df = df.drop(columns=[c for c in f.columns if c in df.columns and c != "facility_id"]).merge(f, on="facility_id", how="left")
    df["date"] = df["event_time"].dt.strftime("%Y-%m-%d")
    return df


@st.cache_data(ttl=5, show_spinner=False)
def load_gold():
    try:
        from deltalake import DeltaTable
    except ImportError:
        return None, None, "Le paquet `deltalake` n'est pas installé (pip install deltalake)."
    opts = ({"AWS_ENDPOINT_URL": ENDPOINT, "AWS_ACCESS_KEY_ID": KEY, "AWS_SECRET_ACCESS_KEY": SECRET,
             "AWS_ALLOW_HTTP": "true", "AWS_REGION": "us-east-1", "AWS_S3_ALLOW_UNSAFE_RENAME": "true"} if IS_S3 else None)
    try:
        dt = DeltaTable(f"{LAKE}/gold/kpi_facility_10min", storage_options=opts)
        hist = pd.DataFrame(dt.history())
        if "timestamp" in hist:
            hist["timestamp"] = pd.to_datetime(hist["timestamp"], unit="ms")
        try:
            data = dt.to_pandas()
        except Exception:
            data = dt.to_pyarrow_table().to_pandas()
        return data, hist, None
    except Exception as ex:
        return None, None, f"Table Delta Gold introuvable ou illisible ({type(ex).__name__}). Lancez part5_pipeline (silver,tumbling)."


@st.cache_data(ttl=15, show_spinner=False)
def inventory():
    import fsspec
    if IS_S3:
        fs, root = fsspec.filesystem("s3", **storage_options()), LAKE[5:]
    else:
        fs, root = fsspec.filesystem("file"), LAKE
    rows = []
    for p in LAYERS:
        try:
            files = [v for v in fs.find(f"{root}/{p}", detail=True).values() if v.get("type") == "file"]
        except Exception:
            files = []
        mtimes = [v.get("LastModified") or v.get("mtime") for v in files]
        mtimes = [pd.Timestamp(m, unit="s") if isinstance(m, (int, float)) else pd.Timestamp(m) for m in mtimes if m is not None]
        rows.append({"zone": p.split("/")[0].capitalize(), "couche": p, "fichiers": len(files),
                     "taille_ko": round(sum(v["size"] for v in files) / 1024, 1),
                     "maj": max(mtimes) if mtimes else pd.NaT, "présente": bool(files)})
    return pd.DataFrame(rows)


# ------------------------------------------------------------------ UI helpers
def empty(msg, cmd=None, icon="📭"):
    extra = f"<div style='margin-top:.5rem'><code>{cmd}</code></div>" if cmd else ""
    st.markdown(f"<div class='un-empty'><div class='icon'>{icon}</div><div>{msg}</div>{extra}</div>", unsafe_allow_html=True)


def section(title, sub=""):
    st.markdown(f"<div class='un-section'>{title}<span>{sub}</span></div>", unsafe_allow_html=True)


def fmt_int(x):
    return f"{int(x):,}".replace(",", " ")


def style(fig, height=360, legend=True, title=None, hover_x=False):
    fig.update_layout(
        height=height, title=dict(text=title or fig.layout.title.text, font=dict(size=15), x=0, xanchor="left"),
        margin=dict(l=10, r=10, t=50 if (title or fig.layout.title.text) else 10, b=10),
        legend=dict(orientation="h", yanchor="bottom", y=1.0, xanchor="right", x=1, title_text="", font=dict(size=11)),
        showlegend=legend, font=dict(family="system-ui, -apple-system, 'Segoe UI', sans-serif"),
        hoverlabel=dict(font_size=12), bargap=0.25, barcornerradius=4,
        paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
    )
    if hover_x:
        fig.update_layout(hovermode="x unified")
    fig.update_xaxes(showgrid=False, linecolor="rgba(128,128,128,.45)", title_font=dict(size=12))
    fig.update_yaxes(gridcolor="rgba(128,128,128,.18)", zeroline=False, title_font=dict(size=12))
    fig.update_traces(selector=dict(type="scatter", mode="lines"), line=dict(width=2))
    return fig


def show(fig, **kw):
    st.plotly_chart(style(fig, **kw), config={"displaylogo": False, "modeBarButtonsToRemove": ["lasso2d", "select2d"]})


def download(df, name, label="⬇️ Exporter CSV"):
    st.download_button(label, df.to_csv(index=False).encode("utf-8"), f"{name}.csv", "text/csv", key=f"dl_{name}")


# ------------------------------------------------------------------ tabs
def tab_overview(df, cmap):
    arr = df[df.status == "ARRIVED"]
    care = df[(df.status == "CARE_STARTED") & df.wait_minutes.notna()]
    tri = df[df.status == "TRIAGED"]
    c = st.columns(6)
    c[0].metric("Passages", fmt_int(arr.visit_id.nunique()), help="Visites distinctes au statut ARRIVED")
    c[1].metric("Événements", fmt_int(len(df)))
    c[2].metric("Patients", fmt_int(df.patient_id.nunique()))
    c[3].metric("Attente moyenne", f"{care.wait_minutes.mean():.1f} min" if len(care) else "—",
                help="Moyenne de wait_minutes à la prise en charge (CARE_STARTED)")
    c[4].metric("Cas prioritaires P1–P2", f"{(tri.priority <= 2).mean() * 100:.1f} %" if len(tri) else "—")
    c[5].metric("Transferts", fmt_int((df.status == "TRANSFERRED").sum()))
    if arr.empty:
        return empty("Aucun passage avec les filtres actuels.")

    # ---- arrivals over time
    l, r = st.columns([3, 1], vertical_alignment="bottom")
    with l:
        section("Arrivées dans le temps", "par ville")
    gran = r.segmented_control("Granularité", ["Heure", "Jour"], default="Jour", label_visibility="collapsed") or "Jour"
    freq = "60min" if gran == "Heure" else "1D"
    ts = arr.assign(t=arr.event_time.dt.floor(freq)).groupby(["t", "city"]).size().reset_index(name="passages")
    fig = px.line(ts, x="t", y="passages", color="city", color_discrete_map=cmap,
                  category_orders={"city": list(cmap)}, labels={"t": "", "passages": "Passages", "city": "Ville"})
    show(fig, height=340, hover_x=True)

    # ---- city / type split
    l, r = st.columns([3, 2])
    with l:
        by_city = arr.groupby("city").size().reset_index(name="passages").sort_values("passages", ascending=True)
        fig = px.bar(by_city, x="passages", y="city", color="city", orientation="h", text="passages",
                     color_discrete_map=cmap, labels={"city": "", "passages": "Passages"})
        fig.update_traces(texttemplate="%{text:,}", textposition="outside", cliponaxis=False)
        fig.update_yaxes(categoryorder="total ascending")
        show(fig, height=300, legend=False, title="Passages par ville")
    if "facility_type" in arr:
        with r:
            by_type = arr.groupby("facility_type").size().reset_index(name="passages")
            by_type["type"] = by_type.facility_type.map(TYPE_LABELS).fillna(by_type.facility_type)
            fig = px.pie(by_type, names="type", values="passages", hole=.6, color="facility_type",
                         color_discrete_map=TYPE_COLORS)
            fig.update_traces(textinfo="percent", marker=dict(line=dict(color="rgba(255,255,255,.9)", width=2)),
                              hovertemplate="<b>%{label}</b><br>%{value:,} passages<extra></extra>")
            fig.add_annotation(text=f"<b>{fmt_int(by_type.passages.sum())}</b><br><span style='font-size:11px'>passages</span>",
                               showarrow=False, font=dict(size=16))
            style(fig, height=300, title="Par type d'établissement")
            fig.update_layout(legend=dict(orientation="v", yanchor="middle", y=0.5, xanchor="left", x=1.02))
            st.plotly_chart(fig, config={"displaylogo": False})

    # ---- map
    if "latitude" in arr and arr.latitude.notna().any():
        section("Carte des établissements", "taille = nombre de passages · couleur = type")
        per = (arr.groupby(["facility_id", "facility_name", "facility_type", "city", "latitude", "longitude"])
                  .size().reset_index(name="passages"))
        w = care.groupby("facility_id").wait_minutes.mean().round(1)
        per["attente"] = per.facility_id.map(w)
        per["type"] = per.facility_type.map(TYPE_LABELS)
        fig = px.scatter_map(per, lat="latitude", lon="longitude", size="passages", color="facility_type",
                             color_discrete_map=TYPE_COLORS, size_max=26, zoom=5.4, opacity=.85, map_style=MAP_STYLE,
                             center=dict(lat=33.7, lon=-6.9), hover_name="facility_name",
                             hover_data={"city": True, "type": True, "passages": ":,", "attente": True,
                                         "facility_type": False, "latitude": False, "longitude": False},
                             labels={"city": "Ville", "type": "Type", "passages": "Passages", "attente": "Attente moy. (min)",
                                     "facility_type": "Type"})
        fig.for_each_trace(lambda t: t.update(name=TYPE_LABELS.get(t.name, t.name)))
        show(fig, height=520)


def tab_wait(df, cmap):
    care = df[(df.status == "CARE_STARTED") & df.wait_minutes.notna()].copy()
    tri = df[df.status == "TRIAGED"]
    if care.empty:
        return empty("Aucune prise en charge avec les filtres actuels.")
    care["tranche"] = pd.cut(care.wait_minutes, [-np.inf, 14.999, 45, np.inf],
                             labels=list(BAND_COLORS)).astype(str)
    care["priorité"] = care.priority.astype("Int64").astype(str)

    q = care.wait_minutes.quantile([.5, .9])
    c = st.columns(4)
    c[0].metric("Prises en charge", fmt_int(len(care)))
    c[1].metric("Attente médiane", f"{q[.5]:.0f} min")
    c[2].metric("90ᵉ centile", f"{q[.9]:.0f} min")
    c[3].metric("Attentes > 45 min", f"{(care.wait_minutes > 45).mean() * 100:.1f} %")

    prio_order = {"priorité": sorted(care["priorité"].unique())}
    l, r = st.columns(2)
    with l:
        fig = px.histogram(care, x="wait_minutes", nbins=40, color="priorité", color_discrete_map=PRIO_COLORS,
                           category_orders=prio_order, labels={"wait_minutes": "Attente (min)", "priorité": "Priorité"})
        fig.update_layout(yaxis_title="Prises en charge")
        fig.update_xaxes(range=[0, float(care.wait_minutes.quantile(.995))])
        show(fig, title="Distribution des délais d'attente")
    with r:
        fig = px.box(care, x="priorité", y="wait_minutes", color="priorité", color_discrete_map=PRIO_COLORS,
                     category_orders=prio_order, labels={"wait_minutes": "Attente (min)", "priorité": "Priorité"})
        show(fig, legend=False, title="Attente selon la priorité (1 = plus urgent)")

    l, r = st.columns(2)
    with l:
        band = care.groupby(["city", "tranche"]).size().reset_index(name="n")
        band["part"] = band.n / band.groupby("city").n.transform("sum") * 100
        fig = px.bar(band, x="part", y="city", color="tranche", orientation="h", color_discrete_map=BAND_COLORS,
                     category_orders={"tranche": list(BAND_COLORS)}, custom_data=["n"],
                     labels={"part": "Part des prises en charge (%)", "city": "", "tranche": "Tranche"})
        fig.update_traces(hovertemplate="%{y} · %{fullData.name}<br>%{x:.1f} % (%{customdata[0]:,})<extra></extra>",
                          marker_line=dict(width=1.5, color="rgba(255,255,255,.9)"))
        show(fig, title="Tranches d'attente par ville")
    with r:
        if "facility_type" in care:
            g = care.groupby(["city", "facility_type"]).wait_minutes.mean().round(1).reset_index()
            g["type"] = g.facility_type.map(TYPE_LABELS)
            fig = px.bar(g, x="city", y="wait_minutes", color="facility_type", barmode="group",
                         color_discrete_map=TYPE_COLORS, category_orders={"facility_type": TYPE_ORDER},
                         labels={"wait_minutes": "Attente moy. (min)", "city": "", "facility_type": "Type"})
            fig.for_each_trace(lambda t: t.update(name=TYPE_LABELS.get(t.name, t.name)))
            show(fig, title="Attente moyenne par ville et type")

    l, r = st.columns(2)
    with l:
        heat = tri.pivot_table(index="city", columns="priority", values="visit_id", aggfunc="count", fill_value=0)
        heat.columns = [f"P{int(c)}" for c in heat.columns]
        fig = px.imshow(heat, text_auto=",", aspect="auto", labels=dict(x="Priorité", y="", color="Triages"),
                        color_continuous_scale=SEQ)
        fig.update_xaxes(side="top")
        show(fig, title="Triages : ville × priorité")
    with r:
        dep = care.groupby("department").wait_minutes.agg(["mean", "size"]).round(1).sort_values("mean").reset_index()
        fig = px.bar(dep, x="mean", y="department", orientation="h", text="mean", custom_data=["size"],
                     labels={"mean": "Attente moy. (min)", "department": ""})
        fig.update_traces(marker_color=SLOTS[0], texttemplate="%{text:.1f}", textposition="outside", cliponaxis=False,
                          hovertemplate="<b>%{y}</b><br>%{x:.1f} min · %{customdata[0]:,} prises en charge<extra></extra>")
        show(fig, legend=False, title="Attente moyenne par service")


def tab_gold(stream_df, cmap):
    l, r = st.columns([3, 1], vertical_alignment="center")
    l.caption("Table Delta `gold/kpi_facility_10min` (fenêtres tumbling de 10 min) et qualité du Silver streaming.")
    auto = r.toggle("Live · 10 s", value=False, help="Rafraîchit cette section toutes les 10 secondes")

    def body():
        gold, hist, err = load_gold()
        if err:
            empty(err, icon="⚡")
        else:
            cities = sorted(gold.city.dropna().unique())
            sel = st.pills("Villes", cities, default=cities, selection_mode="multi", key="gold_city") or cities
            g = gold[gold.city.isin(sel)].copy()
            g["window_start"] = pd.to_datetime(g.window_start)
            c = st.columns(4)
            c[0].metric("Fenêtres", fmt_int(len(g)))
            c[1].metric("Passages cumulés", fmt_int(g.nb_passages.sum()))
            c[2].metric("Attente moyenne", f"{g.attente_moy.mean():.1f} min" if g.attente_moy.notna().any() else "—")
            c[3].metric("Dernière fenêtre", g.window_start.max().strftime("%d/%m %H:%M") if len(g) else "—")
            l, r = st.columns(2)
            with l:
                p = g.groupby(["window_start", "city"]).nb_passages.sum().reset_index()
                show(px.area(p, x="window_start", y="nb_passages", color="city", color_discrete_map=cmap,
                             labels={"window_start": "", "nb_passages": "Passages", "city": "Ville"}),
                     title="Passages / 10 min", hover_x=True)
            with r:
                w = g.groupby(["window_start", "city"]).attente_moy.mean().reset_index()
                show(px.line(w, x="window_start", y="attente_moy", color="city", color_discrete_map=cmap,
                             labels={"window_start": "", "attente_moy": "Attente moy. (min)", "city": "Ville"}),
                     title="Attente moyenne / 10 min", hover_x=True)
            with st.expander("📋 Dernières fenêtres", expanded=False):
                last = g.sort_values("window_start", ascending=False).head(200)
                st.dataframe(last, hide_index=True, column_config={
                    "window_start": st.column_config.DatetimeColumn("Début", format="DD/MM HH:mm"),
                    "window_end": st.column_config.DatetimeColumn("Fin", format="DD/MM HH:mm"),
                    "attente_moy": st.column_config.NumberColumn("Attente moy.", format="%.1f min")})
                download(last, "gold_kpi_10min")
            with st.expander("🕓 Historique Delta (DESCRIBE HISTORY)"):
                cols = [c for c in ["version", "timestamp", "operation", "operationParameters"] if c in hist.columns]
                st.dataframe(hist[cols].sort_values("version", ascending=False), hide_index=True)

        section("Qualité du Silver streaming", "déduplication (visit_id, status)")
        if stream_df is None:
            empty("`silver/urgences_clean` est vide.", "spark-submit part5_pipeline.py silver")
        else:
            tot = len(stream_df)
            dist = stream_df[["visit_id", "status"]].drop_duplicates().shape[0]
            q = st.columns(4)
            q[0].metric("Lignes Silver", fmt_int(tot))
            q[1].metric("(visit_id, status) distincts", fmt_int(dist))
            q[2].metric("Doublons restants", fmt_int(tot - dist), delta="OK" if tot == dist else "à vérifier",
                        delta_color="normal" if tot == dist else "inverse", delta_arrow="off")
            q[3].metric("Dernier événement", stream_df.event_time.max().strftime("%d/%m %H:%M:%S"))

    st.fragment(run_every=10 if auto else None)(body)()


SCHEMA = {"Tanger": (0.0, 2.6), "Rabat": (2.6, 2.6), "Casablanca": (0.0, 0.0), "Marrakech": (2.6, 0.0)}


def city_centers(f):
    """Schematic 2x2 placement for the known cities (north row / south row); others follow on a grid."""
    out, extra = {}, 0
    for c in sorted(f.city.dropna().unique()):
        if c in SCHEMA:
            out[c] = SCHEMA[c]
        else:
            out[c] = (5.2 + 2.6 * (extra // 2), 2.6 * (extra % 2)); extra += 1
    return out


def build_network(edges, fac, group, min_w, layout):
    tr = edges[edges.relationship == "TRANSFERRED_TO"]
    f = fac.rename(columns={"type": "facility_type"}).set_index("facility_id")
    agg = tr.groupby(["src", "dst"]).size().reset_index(name="w")
    agg = agg[agg.src.isin(f.index) & agg.dst.isin(f.index)]
    ids = set(f.index) if group == ALL else set(f.index[f.hospital_group == group])
    if group != ALL:
        agg = agg[agg.src.isin(ids) & agg.dst.isin(ids)]
    agg = agg[agg.w >= min_w]
    G = nx.DiGraph()
    G.add_nodes_from(ids)
    for r in agg.itertuples():
        G.add_edge(r.src, r.dst, weight=r.w)
    if layout == "Par ville":
        pos = {}
        centers = city_centers(f)
        for city, sub in f.loc[sorted(ids)].groupby("city"):
            (x0, y0), k = centers[city], len(sub)
            # CHU in the middle, other facilities on a ring around it
            ring = [n for n in sub.index if sub.loc[n, "facility_type"] != "CHU"]
            for n in sub.index.difference(ring):
                pos[n] = (x0, y0)
            for i, n in enumerate(ring):
                a = 2 * np.pi * i / max(len(ring), 1) + np.pi / 2
                pos[n] = (x0 + 0.85 * np.cos(a), y0 + 0.85 * np.sin(a))
    else:
        pos = nx.spring_layout(G, seed=3, k=1.5, weight="weight")
    return G, pos, f


def tab_network():
    edges, fac = read_parquet("gold/graph_export/edges"), read_facilities()
    if edges is None or fac is None:
        return empty("Graphe indisponible : il est exporté dans `gold/graph_export`.", "spark-submit part6_graphframes.py", icon="🕸️")
    gx = read_parquet("gold/graph_analysis/graphx_metrics")
    gf = read_parquet("gold/graph_analysis/facility_metrics_graphframes")
    gcolors = palette(fac.hospital_group.dropna().unique(), GROUP_ORDER)

    with st.container(border=True):
        c = st.columns([2, 2, 3])
        group = c[0].selectbox("Groupe hospitalier", [ALL] + sorted(fac.hospital_group.unique()))
        layout = c[1].segmented_control("Disposition", ["Par ville", "Force (spring)"], default="Par ville") or "Par ville"
        min_w = c[2].slider("Poids minimum d'une arête (nb transferts)", 1, 30, 1)
    G, pos, f = build_network(edges, fac, group, min_w, layout)
    pr = gx.set_index("id").pagerank_weighted.to_dict() if gx is not None else {}

    fig = go.Figure()
    ws = np.array([d["weight"] for *_, d in G.edges(data=True)])
    if len(ws):
        lvl = np.digitize(ws, np.quantile(ws, [.5, .8, .95]))
        for k in range(4):
            xs, ys = [], []
            for (u, v), lv in zip(G.edges(), lvl):
                if lv == k:
                    xs += [pos[u][0], pos[v][0], None]; ys += [pos[u][1], pos[v][1], None]
            if xs:
                fig.add_trace(go.Scatter(x=xs, y=ys, mode="lines", line=dict(width=0.6 + 1.4 * k, color=f"rgba(110,120,140,{.18 + .14 * k})"),
                                         hoverinfo="skip", showlegend=False))
    if layout == "Par ville":
        centers = city_centers(f)
        for city in sorted(f.loc[sorted(G.nodes)].city.unique()):
            x0, y0 = centers[city]
            fig.add_shape(type="circle", x0=x0 - 1.2, x1=x0 + 1.2, y0=y0 - 1.2, y1=y0 + 1.2, layer="below",
                          line=dict(color="rgba(128,128,128,.25)", dash="dot"), fillcolor="rgba(128,128,128,.04)")
            fig.add_annotation(x=x0, y=y0 - 1.32, text=f"<b>{city}</b>", showarrow=False, font=dict(size=13, color="rgba(128,128,128,.95)"))
    strength = {n: G.in_degree(n, weight="weight") + G.out_degree(n, weight="weight") for n in G}
    for t, color in TYPE_COLORS.items():
        nodes = [n for n in G if f.loc[n, "facility_type"] == t]
        if not nodes:
            continue
        fig.add_trace(go.Scatter(
            x=[pos[n][0] for n in nodes], y=[pos[n][1] for n in nodes], mode="markers+text", name=TYPE_LABELS[t],
            text=nodes, textposition="top center", textfont=dict(size=9), cliponaxis=False,
            marker=dict(size=[9 + 1.6 * np.sqrt(strength[n]) for n in nodes], color=color, line=dict(width=2, color="white")),
            hovertext=[f"<b>{f.loc[n, 'name']}</b><br>{f.loc[n, 'hospital_group']} · {f.loc[n, 'city']}<br>"
                       f"entrants : {G.in_degree(n, weight='weight')} · sortants : {G.out_degree(n, weight='weight')}"
                       + (f"<br>PageRank pondéré : {pr[n]:.3f}" if n in pr else "") for n in nodes], hoverinfo="text"))
    fig.update_layout(xaxis=dict(visible=False), yaxis=dict(visible=False, scaleanchor="x" if layout == "Par ville" else None))
    show(fig, height=640, title=f"Transferts entre établissements · {G.number_of_edges()} liens")

    tr = edges[edges.relationship == "TRANSFERRED_TO"].copy()
    gmap = f.hospital_group.to_dict()
    tr["src_group"], tr["dst_group"], tr["dst_type"] = tr.src.map(gmap), tr.dst.map(gmap), tr.dst.map(f.facility_type.to_dict())
    viol = tr[(tr.src_group != tr.dst_group) & (tr.dst_type != "CHU")]
    section("Contrôles d'intégrité", "règles métier sur les transferts")
    c = st.columns(4)
    c[0].metric("Transferts total", fmt_int(len(tr)))
    c[1].metric("Inter-groupes vers non-CHU", fmt_int(len(viol)), help="Interdit : un transfert inter-groupes doit viser un CHU",
                delta="conforme" if viol.empty else "violation", delta_color="normal" if viol.empty else "inverse", delta_arrow="off")
    n_missing = int((~tr.dst.isin(f.index)).sum())
    c[2].metric("Vers établissement inexistant", fmt_int(n_missing),
                delta="conforme" if n_missing == 0 else "violation", delta_color="normal" if n_missing == 0 else "inverse", delta_arrow="off")
    n_self = int((tr.src == tr.dst).sum())
    c[3].metric("Auto-transferts (A→A)", fmt_int(n_self),
                delta="conforme" if n_self == 0 else "violation", delta_color="normal" if n_self == 0 else "inverse", delta_arrow="off")

    l, r = st.columns(2)
    with l:
        heat = pd.crosstab(tr.src_group, tr.dst_group)
        fig = px.imshow(heat, text_auto=",", aspect="auto", labels=dict(x="Destination", y="Source", color="Transferts"),
                        color_continuous_scale=SEQ)
        show(fig, height=380, title="Transferts entre groupes (source → destination)")
    if gf is not None:
        m = gf.copy()
        if gx is not None:
            m = m.merge(gx.drop(columns=["hospital_group"]).add_suffix("_graphx").rename(columns={"id_graphx": "id"}), on="id", how="left")
        if group != ALL:
            m = m[m.hospital_group == group]
        sort_col = "pagerank_weighted_graphx" if "pagerank_weighted_graphx" in m else "in_deg_all"
        with r:
            top = m.sort_values(sort_col, ascending=False).head(10).iloc[::-1]
            fig = px.bar(top, x=sort_col, y="id", color="hospital_group", orientation="h", color_discrete_map=gcolors,
                         hover_data={"name": True}, labels={sort_col: "PageRank pondéré" if "pagerank" in sort_col else "Degré entrant",
                                                            "id": "", "hospital_group": "Groupe"})
            fig.update_yaxes(categoryorder="total ascending")
            show(fig, height=380, title="Top 10 établissements")
        section("Métriques par établissement", "GraphFrames + GraphX")
        st.dataframe(m.sort_values(sort_col, ascending=False), hide_index=True, column_config={
            sort_col: st.column_config.ProgressColumn(sort_col, format="%.3f" if "pagerank" in sort_col else "%d",
                                                      min_value=0, max_value=float(m[sort_col].max() or 1))})
        download(m, "facility_metrics")
        if gx is None:
            st.info("Résultats GraphX absents : lancez le job GraphX pour voir PageRank et comparer les degrés.", icon="ℹ️")
    else:
        with r:
            empty("`facility_metrics_graphframes` absent.", "spark-submit part6_graphframes.py")


def tab_anomalies():
    an, mo = read_parquet("gold/graph_analysis/anomalies"), read_parquet("gold/graph_analysis/motifs")
    if mo is not None and len(mo):
        section("Motifs détectés", "GraphFrames motif finding")
        c = st.columns(len(mo))
        for col, r in zip(c, mo.itertuples()):
            col.metric(r.motif.replace("_", " ").capitalize(), fmt_int(r.count))
    if an is None:
        return empty("Pas d'anomalies calculées.", "spark-submit part6_graphframes.py", icon="🚨")
    gcolors = palette(an.hospital_group.dropna().unique(), GROUP_ORDER)
    rules_all = sorted(an.rule.unique())
    groups_all = sorted(an.hospital_group.dropna().unique())
    with st.container(border=True):
        c = st.columns(2)
        rules = c[0].multiselect("Règles", rules_all, default=rules_all)
        groups = c[1].pills("Groupes", groups_all, default=groups_all, selection_mode="multi") or []
    a = an[an.rule.isin(rules) & an.hospital_group.isin(groups)]
    if a.empty:
        return empty("Aucune alerte pour cette sélection.", icon="✅")

    section("Alertes par règle", f"{fmt_int(len(a))} alertes")
    cnt = a.groupby(["rule", "hospital_group"]).size().reset_index(name="alertes")
    order = cnt.groupby("rule").alertes.sum().sort_values().index.tolist()
    fig = px.bar(cnt, x="alertes", y="rule", color="hospital_group", orientation="h", color_discrete_map=gcolors,
                 category_orders={"rule": order, "hospital_group": GROUP_ORDER},
                 labels={"rule": "", "alertes": "Alertes", "hospital_group": "Groupe"})
    fig.update_traces(marker_line=dict(width=1.5, color="rgba(255,255,255,.9)"))
    show(fig, height=80 + 46 * len(order))

    q = st.text_input("🔎 Filtrer (entité, détail…)", placeholder="ex. F-001, P-1234…")
    shown = a[a.apply(lambda r: q.lower() in " ".join(map(str, r.values)).lower(), axis=1)] if q else a
    st.dataframe(shown.sort_values(["rule", "hospital_group"]), hide_index=True, height=360,
                 column_config={"rule": "Règle", "entity_id": "Entité", "detail": st.column_config.TextColumn("Détail", width="large"),
                                "hospital_group": "Groupe"})
    download(shown, "anomalies")
    with st.expander("📖 Seuils et interprétation"):
        st.markdown("""
| Règle | Définition | Lecture |
|---|---|---|
| **PATIENT_MANY_TRANSFERS** | patient avec ≥ 4 transferts | parcours anormalement long |
| **LOOP_A_B_A** | A→B puis B→A en < 24 h pour le même patient | peut être légitime (retour après stabilisation) → faux positifs possibles |
| **CROSS_GROUP_NOT_CHU** | transfert inter-groupes vers un non-CHU | **interdit** |
| **LOW_IN_GROUP_SHARE** | établissement recevant surtout des transferts d'autres groupes | mauvaise régulation intra-groupe |
| **HIGH_DEGREE** | degré > moyenne + 2σ | typiquement les CHU : indicateur de **structure**, pas de dysfonctionnement |
""")


def tab_lake():
    inv = inventory()
    present = int(inv["présente"].sum())
    c = st.columns(4)
    c[0].metric("Couches présentes", f"{present} / {len(inv)}")
    c[1].metric("Fichiers", fmt_int(inv.fichiers.sum()))
    c[2].metric("Volume", f"{inv.taille_ko.sum() / 1024:.1f} Mo")
    c[3].metric("Dernière écriture", inv.maj.max().strftime("%d/%m %H:%M") if inv.maj.notna().any() else "—")

    section("Médaillon", "Bronze → Silver → Gold")
    cols = st.columns(3)
    for col, zone, icon in zip(cols, ["Bronze", "Silver", "Gold"], ["🥉", "🥈", "🥇"]):
        z = inv[inv.zone == zone]
        with col.container(border=True):
            st.markdown(f"**{icon} {zone}** · {int(z['présente'].sum())}/{len(z)} couches")
            for r in z.itertuples():
                status = "🟢" if r.présente else "⚪"
                st.markdown(f"{status} `{r.couche.split('/', 1)[1]}` — {fmt_int(r.fichiers)} fichiers · {r.taille_ko:,.0f} Ko")
    st.dataframe(inv.drop(columns=["zone"]), hide_index=True, column_config={
        "présente": st.column_config.CheckboxColumn("Présente"),
        "taille_ko": st.column_config.ProgressColumn("Taille (Ko)", format="%.0f", min_value=0, max_value=float(inv.taille_ko.max() or 1)),
        "maj": st.column_config.DatetimeColumn("Dernière MAJ", format="DD/MM/YYYY HH:mm")})
    st.caption("Équivalent de `mc ls --recursive local/lake/`.")


# ------------------------------------------------------------------ main
with st.sidebar:
    st.markdown("<div class='un-side-title'>⚙️ Paramètres</div>", unsafe_allow_html=True)
    source = st.radio("Source des événements", [SRC_HIST, SRC_STREAM],
                      captions=["Silver batch (Partie 3)", "Silver streaming dédupliqué (Partie 5)"])
    if st.button("🔄 Rafraîchir les données", width="stretch"):
        st.cache_data.clear()
        st.rerun()

ev, stream_ev = load_events(source), load_events(SRC_STREAM)
cmap = palette(ev.city.dropna().unique() if ev is not None else [], CITY_ORDER)
fdf = None
if ev is not None:
    with st.sidebar:
        st.divider()
        st.markdown("<div class='un-side-title'>🔎 Filtres</div>", unsafe_allow_html=True)
        dmin, dmax = ev.event_time.min().date(), ev.event_time.max().date()
        rng = st.date_input("Période", (dmin, dmax), min_value=dmin, max_value=dmax, format="DD/MM/YYYY")
        d0, d1 = (rng[0], rng[1]) if isinstance(rng, (tuple, list)) and len(rng) == 2 else (dmin, dmax)
        days = ev.event_time.dt.date
        mask = (days >= d0) & (days <= d1)
        cities = sorted(ev.city.dropna().unique())
        mask &= ev.city.isin(st.multiselect("Villes", cities, default=cities))
        if "hospital_group" in ev and ev.hospital_group.notna().any():
            groups = sorted(ev.hospital_group.dropna().unique())
            mask &= ev.hospital_group.isin(st.multiselect("Groupes hospitaliers", groups, default=groups))
        if "facility_type" in ev and ev.facility_type.notna().any():
            types = [t for t in TYPE_ORDER if t in set(ev.facility_type.dropna())] + \
                    sorted(set(ev.facility_type.dropna()) - set(TYPE_ORDER))
            mask &= ev.facility_type.isin(st.multiselect("Types d'établissement", types, default=types,
                                                         format_func=lambda t: TYPE_LABELS.get(t, t)))
        fdf = ev[mask]
        st.caption(f"**{fmt_int(len(fdf))}** / {fmt_int(len(ev))} événements retenus")
with st.sidebar:
    st.divider()
    st.caption(f"Data Lake : `{LAKE}`" + (f"  \nEndpoint : `{ENDPOINT}`" if IS_S3 else ""))

# ---- hero banner
ok = ev is not None
last = ev.event_time.max().strftime("%d/%m/%Y %H:%M") if ok else "—"
dot = "#0aac23" if ok else "#dc3c3d"
st.markdown(f"""
<div class="un-hero">
  <div><h1>🏥 UrgenceNet.ma</h1><p>Tableau de bord des urgences hospitalières · Maroc</p></div>
  <div class="un-pills">
    <span class="un-pill"><span class="un-dot" style="background:{dot}"></span>{'Lake connecté' if ok else 'Données absentes'}</span>
    <span class="un-pill">Source : <b>{'Batch' if source == SRC_HIST else 'Streaming'}</b></span>
    <span class="un-pill">Dernier événement : <b>{last}</b></span>
    <span class="un-pill">Établissements : <b>{fmt_int(ev.facility_id.nunique()) if ok else '—'}</b></span>
  </div>
</div>""", unsafe_allow_html=True)

t = st.tabs(["📊 Vue d'ensemble", "⏱️ Attente & priorités", "⚡ KPI temps réel", "🕸️ Réseau de transferts", "🚨 Anomalies", "🗄️ Data Lake"])
with t[0]:
    if fdf is not None:
        tab_overview(fdf, cmap)
    else:
        empty(f"Aucune donnée pour « {source} ».", "spark-submit part3_sql.py   ·   spark-submit part5_pipeline.py")
with t[1]:
    if fdf is not None:
        tab_wait(fdf, cmap)
    else:
        empty("Aucune donnée.")
with t[2]:
    tab_gold(stream_ev, cmap)
with t[3]:
    tab_network()
with t[4]:
    tab_anomalies()
with t[5]:
    tab_lake()
