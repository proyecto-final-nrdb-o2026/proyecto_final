"""Trace one FIRMS detection from the raw CSV row to the strategic query result.

Writes ``docs/trazabilidad.md``. Without ``--event-id`` it picks the most
intense detection of the Canadian province and week flagged as peak by Q2.
"""

from __future__ import annotations

import argparse
import csv
import itertools
import os
import sys
from datetime import date, datetime
from pathlib import Path
from urllib.parse import quote_plus

import pandas as pd
import pyarrow.compute as pc
import pyarrow.dataset as ds
from dotenv import load_dotenv
from pyarrow import fs
from pymongo import MongoClient

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from etl.firms_common import cell_index  # noqa: E402

RESULTS_DIR = PROJECT_ROOT / "docs" / "resultados"
OUTPUT = PROJECT_ROOT / "docs" / "trazabilidad.md"
RAW_ROOT = PROJECT_ROOT / "data" / "raw" / "firms"
RENAMES = {"_id": "event_id"}


def connect():
    load_dotenv(PROJECT_ROOT / ".env")
    bucket = os.getenv("ANALYTICS_BUCKET", "firms-analytics")
    s3 = fs.S3FileSystem(access_key="firms-spark", secret_key=os.environ["MINIO_SPARK_PASSWORD"],
                         endpoint_override=f"127.0.0.1:{os.getenv('MINIO_API_PORT', '9000')}",
                         scheme="http", region="us-east-1")
    database = os.getenv("MONGO_DATABASE", "firms")
    mongo = MongoClient(
        f"mongodb://firms_spark:{quote_plus(os.environ['MONGO_SPARK_PASSWORD'])}@127.0.0.1:"
        f"{os.getenv('MONGO_PORT', '27017')}/?authSource={database}&readConcernLevel=majority",
        serverSelectionTimeoutMS=5000,
    )
    return bucket, s3, mongo[database][os.getenv("MONGO_COLLECTION", "events")]


def parquet_rows(s3, path: str, expression) -> list[dict]:
    dataset = ds.dataset(path, filesystem=s3, format="parquet", partitioning="hive")
    return dataset.to_table(filter=expression).to_pylist()


def default_event(bucket, s3, version) -> str:
    q2 = pd.read_csv(RESULTS_DIR / "q2_canada_2023.csv")
    peak = q2[q2["is_peak_week"] == True].sort_values("frp_total_mw", ascending=False).iloc[0]  # noqa: E712
    week = date.fromisoformat(str(peak["week_start"]))
    rows = parquet_rows(
        s3, f"{bucket}/gold/{version}/detections_enriched",
        (pc.field("acq_month") == week.strftime("%Y-%m")) & (pc.field("country_iso3") == "CAN")
        & (pc.field("admin1_name") == peak["admin1_name"]) & (pc.field("acq_week") == week)
        & pc.field("is_vegetation_fire"),
    )
    if not rows:
        raise SystemExit("No se encontró una detección de la semana pico de Q2.")
    return max(rows, key=lambda row: row["frp"] or 0)["event_id"]


def type_name(value) -> str:
    if value is None:
        return "null"
    return {"str": "string", "int": "int64", "float": "double", "bool": "boolean", "datetime": "timestamp", "Timestamp": "timestamp",
            "date": "date", "dict": "documento"}.get(type(value).__name__, type(value).__name__)


def show(value) -> str:
    if isinstance(value, float):
        return f"{value:,.4f}".rstrip("0").rstrip(".")
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%dT%H:%M:%SZ")
    if isinstance(value, dict):
        return "{…} " + f"{len(value)} campos"
    text = str(value)
    return text if len(text) <= 70 else text[:24] + "…" + text[-12:]


def table(stage: dict, previous: dict | None) -> list[str]:
    lines = ["| Campo | Valor | Tipo | Cambio |", "| --- | --- | --- | --- |"]
    before = {RENAMES.get(key, key): value for key, value in (previous or {}).items()}
    for key, value in stage.items():
        if previous is None:
            change = ""
        elif key not in before:
            change = "**nuevo**"
        elif type_name(before[key]) != type_name(value):
            change = f"**tipo:** {type_name(before[key])} → {type_name(value)}"
        elif show(before[key]) != show(value):
            change = "**valor normalizado**"
        else:
            change = ""
        lines.append(f"| `{key}` | {show(value).replace('|', '/')} | {type_name(value)} | {change} |")
    return lines


def csv_row(document: dict) -> tuple[dict, str]:
    path = RAW_ROOT / document.get("source_product", "") / str(document.get("source_file", ""))
    line = document.get("source_line")
    if path.is_file() and line:
        with path.open(encoding="utf-8-sig", newline="") as handle:
            header = next(csv.reader(handle))
            handle.seek(0)
            raw_line = next(itertools.islice(handle, line - 1, line)).rstrip("\r\n")
        values = next(csv.reader([raw_line]))
        return dict(zip(header, values)), f"`{path.relative_to(PROJECT_ROOT)}`, línea {line}"
    return dict(document.get("raw") or {}), "subdocumento `raw` (copia literal de la fila CSV en MongoDB)"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--event-id", help="Identificador SHA-256 (_id en Mongo, event_id en Parquet).")
    args = parser.parse_args()
    bucket, s3, collection = connect()
    version = (RESULTS_DIR / "VERSION").read_text("utf-8").strip()
    event_id = args.event_id or default_event(bucket, s3, version)

    document = collection.find_one({"_id": event_id})
    if document is None:
        raise SystemExit(f"El event_id {event_id} no existe en MongoDB; no se escribió el reporte.")
    raw, raw_origin = csv_row(document)
    mongo_stage = {key: value for key, value in document.items() if key != "raw"}
    month = document["acq_datetime_utc"].strftime("%Y-%m")
    by_id = (pc.field("acq_month") == month) & (pc.field("event_id") == event_id)
    clean = parquet_rows(s3, f"{bucket}/versions/{version}/detections", by_id)
    enriched = parquet_rows(s3, f"{bucket}/gold/{version}/detections_enriched", by_id)
    if not clean or not enriched:
        raise SystemExit("La detección no aparece en la versión Parquet; no se escribió el reporte.")
    clean, enriched = clean[0], enriched[0]
    clean["acq_month"] = enriched["acq_month"] = month
    cell = parquet_rows(
        s3, f"{bucket}/gold/{version}/daily_cell_activity",
        (pc.field("acq_month") == month) & (pc.field("cell_id") == enriched["cell_id"])
        & (pc.field("acq_date") == enriched["acq_date"]) & (pc.field("satellite") == enriched["satellite"]),
    )
    assert enriched["cell_id"] == cell_index(enriched["latitude"], enriched["longitude"])

    lines = [
        "# Trazabilidad de una detección: del evento crudo a la información estratégica",
        "",
        f"Detección `{event_id}`, versión `{version}`. La misma clave es `_id` en MongoDB y `event_id` en "
        "Parquet; las etapas agregadas se enlazan por `cell_id`, fecha, país y provincia.",
        "",
        "```",
        "CSV FIRMS --> MongoDB firms.events --> versions/<v>/detections --> gold/<v>/detections_enriched",
        "                                                                   --> gold/<v>/daily_cell_activity --> results/<v>/qN",
        "```",
        "",
        "## 1. Evento crudo (CSV de FIRMS)",
        "",
        f"Origen: {raw_origin}. Todo es texto; la fecha y la hora vienen separadas y la hora es `HHMM`.",
        "",
        *table(raw, None),
        "",
        "## 2. Verdad operativa (MongoDB `firms.events`)",
        "",
        "Upsert idempotente con `w: majority`. El `_id` es SHA-256 del producto y la fila; fecha y hora se "
        "combinan en un `Date` BSON UTC y se agregan los metadatos de linaje.",
        "",
        *table(mongo_stage, raw),
        "",
        "## 3. Capa limpia (Parquet `versions/<v>/detections`)",
        "",
        "Spark convierte medidas a `double`, normaliza categorías, valida coordenadas y fecha y deduplica por "
        "identidad.",
        "",
        *table(clean, mongo_stage),
        "",
        "## 4. Capa gold enriquecida (`gold/<v>/detections_enriched`)",
        "",
        "Cruce con la grilla estática de 0.1° (Natural Earth y RESOLVE Ecoregions) y reglas de negocio.",
        "",
        *table(enriched, clean),
        "",
        "## 5. Agregado diario por celda (`gold/<v>/daily_cell_activity`)",
        "",
        "La detección deja de ser un punto y pasa a ser parte de un indicador diario por celda, satélite y región.",
        "",
        *(table(cell[0], None) if cell else ["La detección no es de vegetación; no contribuye a este agregado."]),
        "",
        "## 6. Información estratégica (resultados de las consultas)",
        "",
    ]
    q2 = pd.read_csv(RESULTS_DIR / "q2_canada_2023.csv")
    week = str(enriched["acq_week"])
    q2_row = q2[(q2["admin1_name"] == enriched["admin1_name"]) & (q2["week_start"] == week)]
    q1 = pd.read_csv(RESULTS_DIR / "q1_ranking_paises.csv")
    q1_row = q1[(q1["acq_month"] == month) & (q1["country_iso3"] == enriched["country_iso3"])]
    q3 = pd.read_csv(RESULTS_DIR / "q3_persistencia.csv")
    q3_row = q3[q3["cell_id"] == enriched["cell_id"]]
    q5 = pd.read_csv(RESULTS_DIR / "q5_anomalias.csv")
    q5_row = q5[(q5["country_iso3"] == enriched["country_iso3"]) & (q5["acq_date"] == str(enriched["acq_date"]))]
    for title, frame in (("Q2 · semana de la provincia en la temporada de Canadá 2023", q2_row),
                         ("Q1 · posición del país en el ranking mensual", q1_row),
                         ("Q3 · racha de persistencia de su celda (si está en el top 25)", q3_row),
                         ("Q5 · día anómalo del país (si superó z ≥ 3)", q5_row)):
        lines += [f"**{title}**", ""]
        lines += [frame.to_markdown(index=False, floatfmt=",.1f"), ""] if len(frame) else ["Sin fila para esta detección.", ""]

    frp = enriched.get("frp")
    lines += [
        "## Lectura comparativa",
        "",
        "| Etapa | Qué es | Qué responde |",
        "| --- | --- | --- |",
        f"| CSV | 15 textos; `acq_time` = `{raw.get('acq_time', '')}` | Nada por sí sola: es una medición de un píxel |",
        "| MongoDB | Documento con `_id` determinista, fecha BSON y linaje | ¿Qué se detectó, cuándo, y desde qué archivo? (consulta puntual en ms) |",
        f"| Limpia | Fila tipada; FRP `{show(frp)}` MW como `double` | ¿Es una observación válida y única? |",
        f"| Gold | {enriched.get('region_label')} · {enriched.get('admin1_name')} · {enriched.get('biome_name')}; "
        f"`frp_class` = {enriched.get('frp_class')} | ¿Dónde, en qué ecosistema y con qué intensidad? |",
        f"| Agregado | {cell[0]['detections'] if cell else 0} detecciones de la celda ese día | ¿Cuánta actividad hubo en ese lugar ese día? |",
        "| Resultado | Semana de la provincia, ranking del país y rachas | ¿Dónde y cuándo concentrar vigilancia y recursos? |",
        "",
    ]
    OUTPUT.write_text("\n".join(lines), "utf-8")
    print(f"Reporte: {OUTPUT.relative_to(PROJECT_ROOT)} (event_id {event_id})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
