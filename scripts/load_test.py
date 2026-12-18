"""Load test for the operational MongoDB cluster with real FIRMS rows.

Replays real detections into a temporary sharded database with the same write
concern as the ingestion (w=majority, j=true), at a multiple of the real stream
rate (1.38 events/s) or as fast as possible. Batches that fail because of an
election or a lost primary are retried; upserts with ``$setOnInsert`` make the
retry idempotent. The final majority count is compared with the unique ids sent.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import statistics
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote_plus

from dotenv import load_dotenv
from pymongo import MongoClient, UpdateOne
from pymongo.errors import (
    AutoReconnect, BulkWriteError, ConnectionFailure, NotPrimaryError, OperationFailure,
    ServerSelectionTimeoutError, WTimeoutError,
)
from pymongo.read_concern import ReadConcern
from pymongo.write_concern import WriteConcern

PROJECT_ROOT = Path(__file__).resolve().parents[1]
EVIDENCE_DIR = PROJECT_ROOT / "docs" / "evidencia"
SP_ROOT = PROJECT_ROOT / "data" / "raw" / "firms"
REAL_RATE = 1.38  # Detecciones VIIRS NOAA-20 + NOAA-21 por segundo (8 nov 2026).
RETRYABLE = (AutoReconnect, ConnectionFailure, NotPrimaryError, ServerSelectionTimeoutError, WTimeoutError)
RETRY_BUDGET_SECONDS = 90
# Errores transitorios de red, apagado o elección que mongos devuelve por shard mientras
# un replica set elige primario. Reintentar es seguro: todas las escrituras son upserts
# idempotentes con $setOnInsert.
TRANSIENT_CODES = {6, 7, 50, 64, 89, 91, 133, 189, 202, 262, 9001, 10107, 11600, 11602, 13435, 13436}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--rate-multiplier", type=float, help="Múltiplo del caudal real (1.38 eventos/s).")
    mode.add_argument("--max", action="store_true", help="Sin límite de tasa.")
    parser.add_argument("--duration", type=float, default=60, help="Segundos de carga (por defecto 60).")
    parser.add_argument("--batch-size", type=int, default=1000, help="Tamaño de lote en modo --max.")
    parser.add_argument("--label", default="carga", help="Prefijo del reporte en docs/evidencia/.")
    parser.add_argument("--sample-size", type=int, default=50000, help="Filas reales que se reproducen en ciclo.")
    return parser.parse_args()


def root_client() -> MongoClient:
    load_dotenv(PROJECT_ROOT / ".env")
    user = quote_plus(os.environ["MONGO_ROOT_USER"])
    password = quote_plus(os.environ["MONGO_ROOT_PASSWORD"])
    port = os.getenv("MONGO_PORT", "27017")
    return MongoClient(
        f"mongodb://{user}:{password}@127.0.0.1:{port}/?authSource=admin",
        serverSelectionTimeoutMS=5000, connectTimeoutMS=5000, retryWrites=True,
    )


def load_sample(client: MongoClient, size: int) -> tuple[list[dict], str]:
    """Real FIRMS rows: archive CSVs when present, otherwise a sample of firms.events."""
    for path in sorted(SP_ROOT.glob("VIIRS_NOAA2*_SP/*.csv")):
        with path.open(newline="", encoding="utf-8") as handle:
            rows = [row for _, row in zip(range(size), csv.DictReader(handle))]
        if rows:
            return rows, f"CSV {path.parent.name}/{path.name}"
    database = os.getenv("MONGO_DATABASE", "firms")
    collection = os.getenv("MONGO_COLLECTION", "events")
    rows = list(client[database][collection].aggregate([{"$sample": {"size": size}}, {"$project": {"raw": 1}}]))
    rows = [row["raw"] for row in rows if row.get("raw")]
    if not rows:
        raise SystemExit("No hay CSV históricos ni documentos con `raw` en firms.events para reproducir.")
    return rows, f"muestra de {database}.{collection}"


def create_scratch(client: MongoClient, name: str):
    admin = client.admin
    namespace = f"{name}.events"
    admin.command({"enableSharding": name})
    admin.command({"shardCollection": namespace, "key": {"_id": 1}, "unique": True})
    admin.command({"split": namespace, "middle": {"_id": "8" + "0" * 63}})
    shards = [shard["_id"] for shard in admin.command({"listShards": 1})["shards"]]
    chunks = list(client.config.chunks.find({"uuid": client.config.collections.find_one({"_id": namespace})["uuid"]}))
    if len({chunk["shard"] for chunk in chunks}) == 1 and len(shards) > 1:
        target = next(shard for shard in shards if shard != chunks[0]["shard"])
        admin.command({"moveChunk": namespace, "find": {"_id": "f" * 64}, "to": target})
    return client[name].get_collection(
        "events", write_concern=WriteConcern(w="majority", j=True, wtimeout=15000))


def make_batch(sample: list[dict], start: int, size: int, run_id: str) -> list[UpdateOne]:
    operations = []
    for sequence in range(start, start + size):
        row = sample[sequence % len(sample)]
        stable = "\x1f".join(f"{key}={row[key]}" for key in sorted(row))
        event_id = hashlib.sha256(f"{run_id}\x1e{sequence}\x1e{stable}".encode()).hexdigest()
        document = {"_id": event_id, "sequence": sequence, "raw": row,
                    "ingested_at": datetime.now(timezone.utc)}
        operations.append(UpdateOne({"_id": event_id}, {"$setOnInsert": document}, upsert=True))
    return operations


def write_with_retry(collection, operations, stats) -> None:
    deadline = time.monotonic() + RETRY_BUDGET_SECONDS
    delay = 0.25
    while True:
        try:
            result = collection.bulk_write(operations, ordered=False)
            stats["upserted"] += result.upserted_count
            stats["matched_on_retry"] += result.matched_count
            return
        except (BulkWriteError, OperationFailure) as exc:
            labels = getattr(exc, "_error_labels", set()) or set()
            details = getattr(exc, "details", {}) or {}
            write_errors = details.get("writeErrors", [])
            retryable = ("RetryableWriteError" in labels or details.get("writeConcernErrors")
                         or any(error.get("code") in TRANSIENT_CODES for error in write_errors))
            if not retryable or time.monotonic() > deadline:
                raise
        except RETRYABLE:
            if time.monotonic() > deadline:
                raise
        stats["retries"] += 1
        time.sleep(delay)
        delay = min(delay * 2, 4)


def percentile(values: list[float], fraction: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, round(fraction * (len(ordered) - 1)))]


def run(args) -> dict:
    client = root_client()
    started = datetime.now(timezone.utc)
    scratch_name = f"firms_loadtest_{started:%Y%m%dT%H%M%S}"
    sample, source = load_sample(client, args.sample_size)
    stats = {"upserted": 0, "matched_on_retry": 0, "retries": 0}
    latencies: list[float] = []
    sent = 0
    try:
        collection = create_scratch(client, scratch_name)
        rate = None if args.max else args.rate_multiplier * REAL_RATE
        begin = time.monotonic()
        while (elapsed := time.monotonic() - begin) < args.duration:
            if rate is None:
                size = args.batch_size
            else:
                # Send what the target rate owes so far, at most once per 0.5 s.
                size = int(rate * elapsed) - sent + 1
                if size <= 0:
                    time.sleep(0.05)
                    continue
            operations = make_batch(sample, sent, size, scratch_name)
            batch_started = time.monotonic()
            write_with_retry(collection, operations, stats)
            latencies.append((time.monotonic() - batch_started) * 1000)
            sent += size
            if rate is not None:
                time.sleep(max(0.0, 0.5 - (time.monotonic() - batch_started)))
        wall = time.monotonic() - begin
        final_count = collection.with_options(read_concern=ReadConcern("majority")).count_documents({})
        distribution = {
            shard: count for shard, count in (
                (name, stats_["count"]) for name, stats_ in
                client[scratch_name].command("collStats", "events").get("shards", {}).items())
        }
    finally:
        client.drop_database(scratch_name)
        remaining = scratch_name in client.list_database_names()
        client.close()
    return {
        "label": args.label,
        "started_at_utc": started.isoformat(timespec="seconds"),
        "mode": "max" if args.max else f"{args.rate_multiplier:g}x",
        "target_rate_events_per_s": None if args.max else round(args.rate_multiplier * REAL_RATE, 2),
        "duration_s": round(wall, 2),
        "source": source,
        "write_concern": "w=majority, j=true, wtimeout=15000",
        "events_sent": sent,
        "unique_ids_sent": sent,
        "upserted": stats["upserted"],
        "matched_on_retry": stats["matched_on_retry"],
        "final_majority_count": final_count,
        "lost_events": sent - final_count,
        "duplicates": stats["upserted"] - final_count if stats["upserted"] > final_count else 0,
        "retries": stats["retries"],
        "throughput_events_per_s": round(sent / wall, 1) if wall else 0,
        "batches": len(latencies),
        "batch_latency_ms": {
            "p50": round(percentile(latencies, 0.50), 1),
            "p95": round(percentile(latencies, 0.95), 1),
            "p99": round(percentile(latencies, 0.99), 1),
            "max": round(max(latencies), 1) if latencies else 0,
            "mean": round(statistics.fmean(latencies), 1) if latencies else 0,
        },
        "documents_per_shard": distribution,
        "scratch_database_removed": not remaining,
    }


def write_report(report: dict) -> Path:
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    stamp = report["started_at_utc"].replace(":", "").replace("-", "").replace("+0000", "Z")
    base = EVIDENCE_DIR / f"{report['label']}-{report['mode']}-{stamp}"
    base.with_suffix(".json").write_text(json.dumps(report, indent=2, ensure_ascii=False), "utf-8")
    latency = report["batch_latency_ms"]
    lines = [
        f"# Prueba de carga `{report['label']}` ({report['mode']})",
        "",
        f"- Inicio (UTC): {report['started_at_utc']}",
        f"- Fuente de eventos: {report['source']}",
        f"- Write concern: `{report['write_concern']}`",
        f"- Tasa objetivo: {report['target_rate_events_per_s'] or 'sin límite'} eventos/s",
        "",
        "| Métrica | Valor |",
        "| --- | --- |",
        f"| Duración (s) | {report['duration_s']} |",
        f"| Eventos enviados (ids únicos) | {report['events_sent']:,} |",
        f"| Conteo final (`readConcern: majority`) | {report['final_majority_count']:,} |",
        f"| **Eventos perdidos** | **{report['lost_events']}** |",
        f"| **Duplicados** | **{report['duplicates']}** |",
        f"| Reintentos de lote | {report['retries']} |",
        f"| Throughput (eventos/s) | {report['throughput_events_per_s']:,} |",
        f"| Latencia por lote p50 / p95 / p99 (ms) | {latency['p50']} / {latency['p95']} / {latency['p99']} |",
        f"| Latencia máxima por lote (ms) | {latency['max']} |",
        f"| Documentos por shard | {', '.join(f'{k}: {v:,}' for k, v in report['documents_per_shard'].items())} |",
        f"| Base temporal eliminada | {'sí' if report['scratch_database_removed'] else 'no'} |",
        "",
    ]
    base.with_suffix(".md").write_text("\n".join(lines), "utf-8")
    return base.with_suffix(".md")


def main() -> int:
    args = parse_args()
    report = run(args)
    path = write_report(report)
    print(json.dumps(report, ensure_ascii=False), flush=True)
    print(f"Reporte: {path.relative_to(PROJECT_ROOT)}", file=sys.stderr)
    return 0 if report["lost_events"] == 0 and report["duplicates"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
