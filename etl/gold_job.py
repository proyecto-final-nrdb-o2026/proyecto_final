"""Enrich a published clean FIRMS version and build the gold business tables."""

import argparse
import json
from datetime import datetime, timezone

from pyspark import StorageLevel
from pyspark.sql import functions as F

try:
    from firms_common import (
        CELL_SIZE_DEGREES, LON_CELLS, bucket_root, cell_id_column, path_exists, resolve_version, spark_session,
    )
except ModuleNotFoundError as exc:
    if exc.name != "firms_common":
        raise
    from etl.firms_common import (
        CELL_SIZE_DEGREES, LON_CELLS, bucket_root, cell_id_column, path_exists, resolve_version, spark_session,
    )

OCEAN_LABEL = "Océano / sin país"
GEO_COLUMNS = ["country_iso3", "country_name", "continent", "admin1_name", "biome_name", "ecoregion_name"]
NON_VEGETATION_TYPES = (1, 2, 3)


def static_cells(detections):
    """Cells where most archive (SP) detections are volcanoes, static sources or water."""
    archive = detections.filter(F.col("type").isNotNull())
    return (
        archive.groupBy("cell_id")
        .agg(F.avg(F.col("type").isin(*NON_VEGETATION_TYPES).cast("double")).alias("non_vegetation_share"))
        .filter(F.col("non_vegetation_share") > 0.5)
        .select("cell_id", F.lit(True).alias("is_static_cell"))
    )


def enrich(detections, reference):
    """Attach geography and the business classification columns to every clean detection."""
    with_cell = detections.withColumn("cell_id", cell_id_column())
    present = with_cell.select("cell_id").distinct()
    # Only the cells that actually have detections are broadcast to the executors.
    geo = reference.select("cell_id", *GEO_COLUMNS).join(present, "cell_id", "left_semi")
    enriched = (
        with_cell.join(F.broadcast(geo), "cell_id", "left")
        .join(F.broadcast(static_cells(with_cell)), "cell_id", "left")
    )
    frp = F.col("frp")
    hour_utc = F.hour("acq_datetime_utc") + F.minute("acq_datetime_utc") / 60
    return (
        enriched
        .withColumn("region_label", F.coalesce("country_name", F.lit(OCEAN_LABEL)))
        .withColumn(
            "frp_class",
            F.when(frp.isNull(), "sin_dato").when(frp < 5, "bajo").when(frp < 50, "moderado")
            .when(frp < 500, "alto").otherwise("extremo"),
        )
        .withColumn(
            "is_vegetation_fire",
            F.when(F.col("type") == 0, True)
            .when(F.col("type").isin(*NON_VEGETATION_TYPES), False)
            .otherwise(~F.coalesce("is_static_cell", F.lit(False))),
        )
        .withColumn("is_high_confidence", F.col("confidence").isin("n", "h", "nominal", "high"))
        .withColumn("acq_week", F.to_date(F.date_trunc("week", "acq_datetime_utc")))
        .withColumn("local_solar_hour", F.round(F.pmod(hour_utc + F.col("longitude") / 15, F.lit(24.0)), 2))
        .drop("is_static_cell")
    )


def cell_center(column):
    lat_index = F.floor(F.col(column) / LON_CELLS)
    lon_index = F.col(column) % LON_CELLS
    return (
        F.round(-90 + (lat_index + 0.5) * CELL_SIZE_DEGREES, 2),
        F.round(-180 + (lon_index + 0.5) * CELL_SIZE_DEGREES, 2),
    )


def daily_cell_activity(enriched):
    cell_lat, cell_lon = cell_center("cell_id")
    return (
        enriched.filter("is_vegetation_fire")
        .groupBy("acq_date", "acq_month", "cell_id", "satellite", "region_label", *GEO_COLUMNS)
        .agg(
            F.count(F.lit(1)).alias("detections"),
            F.sum((F.col("daynight") == "D").cast("int")).alias("day_detections"),
            F.sum((F.col("daynight") == "N").cast("int")).alias("night_detections"),
            F.sum(F.col("is_high_confidence").cast("int")).alias("high_confidence_detections"),
            F.round(F.sum("frp"), 3).alias("frp_sum_mw"),
            F.max("frp").alias("frp_max_mw"),
            F.round(F.avg("frp"), 3).alias("frp_mean_mw"),
        )
        .withColumn("cell_lat", cell_lat)
        .withColumn("cell_lon", cell_lon)
    )


def daily_country_activity(enriched):
    return (
        enriched.filter("is_vegetation_fire")
        .groupBy("acq_date", "acq_month", "country_iso3", "country_name", "continent", "region_label", "satellite")
        .agg(
            F.count(F.lit(1)).alias("detections"),
            F.round(F.sum("frp"), 3).alias("frp_sum_mw"),
            F.countDistinct("cell_id").alias("active_cells"),
            F.sum(F.col("frp_class").isin("alto", "extremo").cast("int")).alias("high_intensity_detections"),
        )
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-version", help="Versión limpia en versions/<v>. Por defecto, la más reciente.")
    args = parser.parse_args()
    started_at = datetime.now(timezone.utc)
    spark = spark_session("FIRMS gold")
    spark.sparkContext.setLogLevel("WARN")
    root = bucket_root()
    try:
        version = resolve_version(spark, "versions", args.source_version)
        output = f"{root}/gold/{version}"
        if path_exists(spark, output):
            raise SystemExit(f"{output} ya existe; bórralo si quedó incompleto o usa otra versión.")
        detections = spark.read.parquet(f"{root}/versions/{version}/detections")
        reference = spark.read.parquet(f"{root}/reference/grid_0p1")

        enriched = enrich(detections, reference).persist(StorageLevel.DISK_ONLY)
        input_rows = detections.count()
        enriched.write.mode("errorifexists").partitionBy("acq_month").parquet(f"{output}/detections_enriched")
        enriched_rows = enriched.count()
        if enriched_rows != input_rows:
            raise SystemExit(f"Filas enriquecidas ({enriched_rows}) distintas de las de origen ({input_rows}).")

        cells = daily_cell_activity(enriched)
        cells.write.mode("errorifexists").partitionBy("acq_month").parquet(f"{output}/daily_cell_activity")
        countries = daily_country_activity(enriched)
        countries.write.mode("errorifexists").parquet(f"{output}/daily_country_activity")

        stats = enriched.agg(
            F.sum(F.col("country_iso3").isNull().cast("int")).alias("rows_without_country"),
            F.sum((~F.col("is_vegetation_fire")).cast("int")).alias("non_vegetation_rows"),
            F.sum(F.col("is_vegetation_fire").cast("int")).alias("vegetation_rows"),
        ).first()
        frp_classes = {row["frp_class"]: row["count"] for row in enriched.groupBy("frp_class").count().collect()}
        cell_detections = spark.read.parquet(f"{output}/daily_cell_activity").agg(F.sum("detections")).first()[0]
        report = {
            "source_version": version,
            "started_at_utc": started_at.isoformat(),
            "finished_at_utc": datetime.now(timezone.utc).isoformat(),
            "input_rows": input_rows,
            "detections_enriched_rows": enriched_rows,
            "rows_without_country": stats["rows_without_country"],
            "vegetation_rows": stats["vegetation_rows"],
            "non_vegetation_rows": stats["non_vegetation_rows"],
            "daily_cell_activity_rows": spark.read.parquet(f"{output}/daily_cell_activity").count(),
            "daily_cell_activity_detections": cell_detections,
            "daily_country_activity_rows": spark.read.parquet(f"{output}/daily_country_activity").count(),
            "frp_class_distribution": json.dumps(frp_classes, sort_keys=True),
        }
        if cell_detections != stats["vegetation_rows"]:
            raise SystemExit("daily_cell_activity no suma las detecciones de vegetación.")
        spark.createDataFrame([report]).coalesce(1).write.mode("errorifexists").json(f"{output}/manifest")
        print(json.dumps({"output": output, **report}), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
