#!/usr/bin/env bash
# Usage:  ./submit.sh spark/part2_rdd.py [args]
#         ./submit.sh --class GraphXAnalysis graphx/target/scala-2.12/urgencenet-graphx_2.12-0.1.jar
set -e
export MSYS_NO_PATHCONV=1
PKGS="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262,graphframes:graphframes:0.8.3-spark3.5-s_2.12"
docker exec -w /opt/project spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.driver.host=spark-master \
  --conf spark.jars.ivy=/tmp/.ivy \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key=minioadmin \
  --conf spark.hadoop.fs.s3a.secret.key=minioadmin123 \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  --repositories https://repos.spark-packages.org \
  --packages "$PKGS" \
  --py-files spark/common.py \
  "$@"
