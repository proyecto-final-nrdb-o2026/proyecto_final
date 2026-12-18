"""Run the versioned analytical queries over a published gold version."""

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

try:
    from firms_common import bucket_root, path_exists, resolve_version, spark_session
except ModuleNotFoundError as exc:
    if exc.name != "firms_common":
        raise
    from etl.firms_common import bucket_root, path_exists, resolve_version, spark_session

QUERIES_DIR = Path(__file__).resolve().parent / "queries"
GOLD_TABLES = ("detections_enriched", "daily_cell_activity", "daily_country_activity")


def register_views(spark, gold_path: str) -> None:
    for table in GOLD_TABLES:
        spark.read.parquet(f"{gold_path}/{table}").createOrReplaceTempView(table)


def run_queries(spark, output: str | None, queries_dir: Path = QUERIES_DIR) -> list[dict]:
    """Execute every ``*.sql`` file in name order; write CSV and Parquet when ``output`` is set."""
    results = []
    for sql_file in sorted(queries_dir.glob("*.sql")):
        name = sql_file.stem
        started = time.monotonic()
        frame = spark.sql(sql_file.read_text("utf-8")).cache()
        rows = frame.count()
        if output:
            frame.coalesce(1).write.mode("errorifexists").option("header", True).csv(f"{output}/{name}/csv")
            frame.coalesce(1).write.mode("errorifexists").parquet(f"{output}/{name}/parquet")
        seconds = round(time.monotonic() - started, 2)
        frame.unpersist()
        print(f"{name}: {rows} filas en {seconds} s", flush=True)
        results.append({"query": name, "rows": rows, "seconds": seconds})
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gold-version", help="Versión en gold/<v>. Por defecto, la más reciente.")
    args = parser.parse_args()
    spark = spark_session("FIRMS consultas analíticas")
    spark.sparkContext.setLogLevel("WARN")
    root = bucket_root()
    try:
        version = resolve_version(spark, "gold", args.gold_version)
        output = f"{root}/results/{version}"
        if path_exists(spark, output):
            raise SystemExit(f"{output} ya existe; bórralo si quedó incompleto.")
        started_at = datetime.now(timezone.utc)
        register_views(spark, f"{root}/gold/{version}")
        results = run_queries(spark, output)
        report = {
            "gold_version": version,
            "started_at_utc": started_at.isoformat(),
            "finished_at_utc": datetime.now(timezone.utc).isoformat(),
            "queries": json.dumps(results),
        }
        spark.createDataFrame([report]).coalesce(1).write.mode("errorifexists").json(f"{output}/manifest")
        print(json.dumps({"output": output, **report}), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
