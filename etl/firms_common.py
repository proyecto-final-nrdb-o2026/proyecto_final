"""Shared helpers for the FIRMS Spark jobs and host-side tools."""

import math
import os

CELL_SIZE_DEGREES = 0.1
CELLS_PER_DEGREE = 10
LAT_CELLS = 180 * CELLS_PER_DEGREE
LON_CELLS = 360 * CELLS_PER_DEGREE


def cell_index(latitude: float, longitude: float) -> int:
    """Return the 0.1 degree grid cell used to join detections with the reference."""
    lat_index = min(max(math.floor((latitude + 90) * CELLS_PER_DEGREE), 0), LAT_CELLS - 1)
    lon_index = min(max(math.floor((longitude + 180) * CELLS_PER_DEGREE), 0), LON_CELLS - 1)
    return lat_index * LON_CELLS + lon_index


def cell_id_column(latitude="latitude", longitude="longitude"):
    """Spark expression equivalent to :func:`cell_index`."""
    from pyspark.sql import functions as F

    lat_index = F.least(F.greatest(F.floor((F.col(latitude) + 90) * CELLS_PER_DEGREE), F.lit(0)), F.lit(LAT_CELLS - 1))
    lon_index = F.least(F.greatest(F.floor((F.col(longitude) + 180) * CELLS_PER_DEGREE), F.lit(0)), F.lit(LON_CELLS - 1))
    return (lat_index * LON_CELLS + lon_index).cast("long")


def spark_session(app_name: str):
    """Build a UTC Spark session that reads and writes the analytics bucket in MinIO."""
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.appName(app_name)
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


def bucket_root() -> str:
    return f"s3a://{os.environ['ANALYTICS_BUCKET']}"


def _filesystem(spark, path: str):
    jvm = spark.sparkContext._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    return hadoop_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()), hadoop_path


def path_exists(spark, path: str) -> bool:
    filesystem, hadoop_path = _filesystem(spark, path)
    return bool(filesystem.exists(hadoop_path))


def published_versions(spark, layer: str) -> list[str]:
    """List versions of a layer (``versions`` or ``gold``) whose manifest has ``_SUCCESS``."""
    pattern = f"{bucket_root()}/{layer}/*/manifest/_SUCCESS"
    filesystem, hadoop_path = _filesystem(spark, pattern)
    statuses = filesystem.globStatus(hadoop_path) or []
    # .../<layer>/<version>/manifest/_SUCCESS
    return sorted(status.getPath().getParent().getParent().getName() for status in statuses)


def resolve_version(spark, layer: str, requested: str | None) -> str:
    versions = published_versions(spark, layer)
    if requested:
        if requested not in versions:
            raise SystemExit(f"La versión {requested} no tiene {layer}/<v>/manifest/_SUCCESS.")
        return requested
    if not versions:
        raise SystemExit(f"No hay versiones publicadas en {layer}/.")
    return versions[-1]
