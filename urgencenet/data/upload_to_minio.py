"""Uploads facilities.json + urgences_history.jsonl to MinIO (bucket lake). `--list` only lists the bucket."""
import os, sys
import s3fs

fs = s3fs.S3FileSystem(key=os.getenv("MINIO_USER", "minioadmin"), secret=os.getenv("MINIO_PASSWORD", "minioadmin123"),
                       client_kwargs={"endpoint_url": os.getenv("MINIO_ENDPOINT", "http://localhost:9000")})
if "--list" not in sys.argv:
    if not fs.exists("lake"):
        fs.mkdir("lake")
    for src, key in {"data/facilities.json": "lake/bronze/reference/facilities.json",
                     "data/urgences_history.jsonl": "lake/bronze/history/urgences_history.jsonl"}.items():
        if os.path.exists(src):
            fs.put(src, key); print("uploaded", key)
        else:
            print("MISSING", src); sys.exit(1)
for path, info in sorted(fs.find("lake", detail=True).items()):
    print(f"{info['size']:>12}  {path}")
