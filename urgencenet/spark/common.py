"""Shared config: SparkSession (S3A/MinIO + Delta), schemas, paths."""
import os
from pyspark.sql import SparkSession
from pyspark.sql.types import (StructType, StructField, StringType, IntegerType, TimestampType, LongType, DoubleType)

BASE = "s3a://lake"
KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
PACKAGES = ",".join([
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1", "io.delta:delta-spark_2.12:3.2.0",
    "org.apache.hadoop:hadoop-aws:3.3.4", "com.amazonaws:aws-java-sdk-bundle:1.12.262",
    "graphframes:graphframes:0.8.3-spark3.5-s_2.12"])

EVENT_SCHEMA = StructType([
    StructField("visit_id", StringType()), StructField("patient_id", StringType()),
    StructField("facility_id", StringType()), StructField("city", StringType()),
    StructField("status", StringType()), StructField("priority", IntegerType()),
    StructField("wait_minutes", IntegerType()), StructField("department", StringType()),
    StructField("desk_id", StringType()), StructField("transfer_to", StringType()),
    StructField("event_time", TimestampType())])

FACILITY_SCHEMA = StructType([
    StructField("facility_id", StringType()), StructField("name", StringType()),
    StructField("city", StringType()), StructField("hospital_group", StringType()),
    StructField("type", StringType()), StructField("beds", IntegerType()),
    StructField("latitude", DoubleType()), StructField("longitude", DoubleType())])


def get_spark(app):
    return (SparkSession.builder.appName(app)
            .master(os.getenv("SPARK_MASTER", "spark://spark-master:7077"))
            .config("spark.jars.packages", PACKAGES)
            .config("spark.jars.repositories", "https://repos.spark-packages.org")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.hadoop.fs.s3a.endpoint", os.getenv("MINIO_ENDPOINT", "http://minio:9000"))
            .config("spark.hadoop.fs.s3a.access.key", os.getenv("MINIO_USER", "minioadmin"))
            .config("spark.hadoop.fs.s3a.secret.key", os.getenv("MINIO_PASSWORD", "minioadmin123"))
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config("spark.sql.shuffle.partitions", "8")
            .getOrCreate())
