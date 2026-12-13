# Dashboard UrgenceNet.ma (Streamlit)

```
pip install -r ui/requirements.txt
streamlit run ui/app.py          # http://localhost:8501
```
Reads the MinIO lake directly (default `s3://lake` on `http://localhost:9000`, minioadmin / minioadmin123).
Override with env vars `LAKE_URI`, `MINIO_ENDPOINT`, `MINIO_USER`, `MINIO_PASSWORD`.
Tabs fill in as the pipeline layers get produced: Silver (Part 3 / 5), Delta Gold (Part 5), graph outputs (Part 6).

Run it from the `urgencenet/` folder so Streamlit picks up the theme in `.streamlit/config.toml` (light and dark).
Sidebar filters (period, city, group, type) apply to the first two tabs; tables have CSV export.
