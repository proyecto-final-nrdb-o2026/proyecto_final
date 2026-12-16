"""Normalize operational FIRMS events and write a Parquet dataset to MinIO."""

import argparse
import json
import os
import re
from datetime import datetime, timezone
from urllib.parse import quote

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType


MEASUREMENTS = ("latitude", "longitude", "bright_ti4", "bright_ti5", "scan", "track", "frp")
TEXT_FIELDS = (
    "_id", "source_product", "source_kind", "source_file", "source_line",
    "satellite", "instrument", "confidence", "version", "daynight", "type",
    "acq_datetime_utc", "ingested_at",
)
ALIASES = {"bright_ti4": "brightness", "bright_ti5": "brightness_2"}
INPUT_SCHEMA = StructType([StructField(name, StringType()) for name in TEXT_FIELDS + MEASUREMENTS])


def read_mongo(spark):
    database = os.environ["MONGO_DATABASE"]
    host = os.environ["MONGO_HOST"]
    password = quote(os.environ["MONGO_SPARK_PASSWORD"], safe="")
    auth_source = quote(database, safe="")
    uri = (
        f"mongodb://firms_spark:{password}@{host}:27017/"
        f"?authSource={auth_source}&readConcernLevel=majority&serverSelectionTimeoutMS=15000"
    )
    # Project a stable wire schema even when a Mongo document predates the
    # current ingestion job or stores a numeric value as a string.
    projection = {}
    for name in INPUT_SCHEMA.fieldNames():
        value = {"$ifNull": [f"${name}", f"${ALIASES[name]}"]} if name in ALIASES else f"${name}"
        projection[name] = {"$convert": {"input": value, "to": "string", "onError": None}}
    return (
        spark.read.format("mongodb")
        .option("connection.uri", uri)
        .option("database", database)
        .option("collection", os.environ["MONGO_COLLECTION"])
        .option("aggregation.pipeline", json.dumps([{"$project": projection}]))
        .schema(INPUT_SCHEMA)
        .load()
    )


def normalize(events):
    numeric = {name: F.col(name).try_cast("double") for name in MEASUREMENTS}
    acquired = F.col("acq_datetime_utc").try_cast("timestamp")
    quality_flags = [
        F.when(F.col("_id").isNull(), "id_invalido"),
        F.when(acquired.isNull(), "fecha_adquisicion_invalida"),
        F.when(~F.coalesce(numeric["latitude"].between(-90, 90), F.lit(False)), "latitud_invalida"),
        F.when(~F.coalesce(numeric["longitude"].between(-180, 180), F.lit(False)), "longitud_invalida"),
    ]
    with_errors = events.withColumn("errores", F.array_compact(F.array(*quality_flags)))
    rejected = with_errors.filter(F.size("errores") > 0)
    valid = with_errors.filter(F.size("errores") == 0).drop("errores").dropDuplicates(["_id"])
    for name, value in numeric.items():
        # Optional measures with failed conversions, NaN or infinite values
        # become null while the source value remains available in Mongo.
        valid = valid.withColumn(name, F.when(F.abs(value) < float("inf"), value))
    valid = (
        valid.withColumnRenamed("_id", "event_id")
        .withColumn("acq_datetime_utc", acquired)
        .withColumn("ingested_at", F.col("ingested_at").try_cast("timestamp"))
        .withColumn("source_line", F.col("source_line").try_cast("long"))
        .withColumn("type", F.col("type").try_cast("int"))
        .withColumn("satellite", F.upper(F.trim("satellite")))
        .withColumn("instrument", F.upper(F.trim("instrument")))
        .withColumn("confidence", F.lower(F.trim("confidence")))
        .withColumn("daynight", F.upper(F.trim("daynight")))
        .withColumn("acq_date", F.to_date("acq_datetime_utc"))
        .withColumn("acq_month", F.date_format("acq_datetime_utc", "yyyy-MM"))
    )
    return valid, rejected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-prefix", help="Prefijo nuevo. Por defecto se genera una versión fechada en UTC.")
    args = parser.parse_args()
    started_at = datetime.now(timezone.utc)
    prefix = args.output_prefix if args.output_prefix is not None else (
        f"versions/{started_at:%Y%m%dT%H%M%S%fZ}"
    )
    if not re.fullmatch(r"[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)*", prefix):
        parser.error("Usa un prefijo relativo con letras, números, guion o guion bajo.")
    spark = (
        SparkSession.builder.appName("FIRMS Mongo a Parquet")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.hadoop.fs.s3a.endpoint", os.environ["MINIO_ENDPOINT"])
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.access.key", "firms-spark")
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_SPARK_PASSWORD"])
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    output = f"s3a://{os.environ['ANALYTICS_BUCKET']}/{prefix}"
    try:
        # Materialize one extraction on disk so both outputs see the same
        # rows without competing for heap with BSON decoding and sorting.
        events = read_mongo(spark).persist(StorageLevel.DISK_ONLY)
        source_count = events.count()
        valid, rejected = normalize(events)
        valid.write.mode("errorifexists").partitionBy("acq_month").parquet(f"{output}/detections")
        rejected.write.mode("errorifexists").parquet(f"{output}/rejected")
        clean_count = spark.read.schema(valid.schema).parquet(f"{output}/detections").count()
        rejected_count = spark.read.parquet(f"{output}/rejected").count()
        report = {
            "started_at_utc": started_at.isoformat(),
            "exported_at_utc": datetime.now(timezone.utc).isoformat(),
            "mongo_rows": source_count,
            "parquet_rows": clean_count,
            "rejected_rows": rejected_count,
            "duplicate_rows": source_count - clean_count - rejected_count,
        }
        spark.createDataFrame([report]).coalesce(1).write.mode("errorifexists").json(f"{output}/manifest")
        print(json.dumps({"output": output, **report}), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
