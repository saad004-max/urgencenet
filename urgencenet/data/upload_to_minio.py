import boto3, sys, os
from botocore.exceptions import ClientError

s3 = boto3.client("s3", endpoint_url="http://localhost:9000",
                  aws_access_key_id="minioadmin", aws_secret_access_key="minioadmin123")
try:
    s3.create_bucket(Bucket="lake")
except ClientError as e:
    print("bucket:", e.response["Error"]["Code"])

uploads = {
    "data/facilities.json": "bronze/reference/facilities.json",
    "data/urgences_history.jsonl": "bronze/history/urgences_history.jsonl",
}
for src, key in uploads.items():
    if os.path.exists(src):
        s3.upload_file(src, "lake", key); print("uploaded", key)
    else:
        print("missing", src)

for page in s3.get_paginator("list_objects_v2").paginate(Bucket="lake"):
    for o in page.get("Contents", []):
        print(f"{o['Size']:>12}  {o['Key']}")