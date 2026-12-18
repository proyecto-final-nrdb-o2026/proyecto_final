"""Point queries on the operational store with measured latency and plans.

Runs with the least-privilege ``firms_ingest`` account through ``mongos``.
Each query runs several times; the report keeps client-side median/p95 latency
and the ``explain`` summary (single shard vs. broadcast, keys and documents
examined).
"""

from __future__ import annotations

import json
import statistics
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from dotenv import load_dotenv  # noqa: E402

from etl.actual import connect_mongo  # noqa: E402

EVIDENCE_DIR = PROJECT_ROOT / "docs" / "evidencia"
REPETITIONS = 20


def plan_summary(explain: dict) -> dict:
    planner = explain.get("queryPlanner", {})
    winning = planner.get("winningPlan", {})
    stats = explain.get("executionStats", {})
    stage = winning.get("stage", "")
    shards = winning.get("shards", [])

    def stages(plan):
        found = [plan.get("stage")]
        for key in ("inputStage", "queryPlan"):
            if key in plan:
                found += stages(plan[key])
        for child in plan.get("inputStages", []):
            found += stages(child)
        return [item for item in found if item]

    shard_stages = sorted({item for shard in shards for item in stages(shard.get("winningPlan", shard))})
    return {
        "router_stage": stage,
        "shards_targeted": len(shards) or 1,
        "shard_stages": shard_stages,
        "keys_examined": stats.get("totalKeysExamined"),
        "docs_examined": stats.get("totalDocsExamined"),
        "returned": stats.get("nReturned"),
        "server_ms": stats.get("executionTimeMillis"),
    }


def timed(callable_, repetitions=REPETITIONS) -> dict:
    callable_()  # warm-up
    samples = []
    for _ in range(repetitions):
        started = time.perf_counter()
        callable_()
        samples.append((time.perf_counter() - started) * 1000)
    ordered = sorted(samples)
    return {"median_ms": round(statistics.median(samples), 2),
            "p95_ms": round(ordered[min(len(ordered) - 1, round(0.95 * (len(ordered) - 1)))], 2)}


def main() -> int:
    load_dotenv(PROJECT_ROOT / ".env")
    client, collection, *_ = connect_mongo()
    database = collection.database
    try:
        latest = collection.find_one({"source_product": {"$exists": True}}, sort=[("acq_datetime_utc", -1)],
                                     projection={"source_product": 1, "acq_datetime_utc": 1})
        if latest is None:
            raise SystemExit("firms.events está vacío.")
        product = latest["source_product"]
        sample_id = collection.find_one({"source_product": product}, projection={"_id": 1})["_id"]
        window_end = latest["acq_datetime_utc"]
        window_start = window_end - timedelta(hours=24)
        queries = [
            ("Detección por `_id`", "find", {"_id": sample_id}, None, None),
            (f"Últimas 100 detecciones de `{product}`", "find", {"source_product": product},
             {"acq_datetime_utc": -1}, 100),
            (f"Conteo de `{product}` en 24 h", "count",
             {"source_product": product, "acq_datetime_utc": {"$gte": window_start, "$lte": window_end}}, None, None),
            ("Conteo nocturno de alta confianza (campos sin índice, contraste)", "count",
             {"daynight": "N", "confidence": "h"}, None, None),
        ]
        results = []
        for title, kind, filter_, sort, limit in queries:
            if kind == "count":
                run = lambda f=filter_: collection.count_documents(f)
                explain = database.command("explain", {"count": collection.name, "query": filter_},
                                           verbosity="executionStats")
            else:
                def run(f=filter_, s=sort, n=limit):
                    cursor = collection.find(f)
                    if s:
                        cursor = cursor.sort(list(s.items()))
                    if n:
                        cursor = cursor.limit(n)
                    return list(cursor)
                command = {"find": collection.name, "filter": filter_}
                if sort:
                    command["sort"] = sort
                if limit:
                    command["limit"] = limit
                explain = database.command("explain", command, verbosity="executionStats")
            results.append({"query": title, "filter": json.loads(json.dumps(filter_, default=str)),
                            **timed(run), **plan_summary(explain)})
    finally:
        client.close()

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    (EVIDENCE_DIR / f"consultas-operativas-{stamp}.json").write_text(
        json.dumps(results, indent=2, ensure_ascii=False), "utf-8")
    lines = [
        "# Consultas operativas sobre `firms.events`",
        "",
        f"- Fecha (UTC): {stamp}",
        f"- Cuenta: `firms_ingest` (solo `find`, `insert`, `update`), vía `mongos`",
        f"- Repeticiones por consulta: {REPETITIONS} (más una de calentamiento)",
        "",
        "| Consulta | Mediana (ms) | p95 (ms) | Plan en el router | Shards | Etapas en shard | Claves examinadas | Docs examinados | Devueltos |",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for row in results:
        lines.append(
            f"| {row['query']} | {row['median_ms']} | {row['p95_ms']} | `{row['router_stage']}` | "
            f"{row['shards_targeted']} | {', '.join(row['shard_stages'])} | {row['keys_examined']:,} | "
            f"{row['docs_examined']:,} | {row['returned']:,} |"
        )
    lines.append("")
    path = EVIDENCE_DIR / f"consultas-operativas-{stamp}.md"
    path.write_text("\n".join(lines), "utf-8")
    print("\n".join(lines))
    print(f"Reporte: {path.relative_to(PROJECT_ROOT)}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
