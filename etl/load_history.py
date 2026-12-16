"""Load FIRMS archive CSVs into the operational collection, one file at a time."""

from __future__ import annotations

import argparse
import csv
import logging
from pathlib import Path
from time import monotonic

from dotenv import load_dotenv
from pymongo.errors import PyMongoError

from etl.actual import (
    PROJECT_ROOT,
    REQUIRED_COLUMNS,
    connect_mongo,
    fingerprint,
    make_output_fields,
    mongo_document,
    transformed_row,
    upsert_documents,
)


ROOT = PROJECT_ROOT / "data" / "raw" / "firms"
PRODUCTS = ("VIIRS_NOAA20_SP", "VIIRS_NOAA21_SP")
LOGGER = logging.getLogger("firms.history")
BATCH_SIZE = 2000


def load_csv(collection, path, product):
    started = monotonic()
    read_count = insert_count = 0
    documents = []
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source, strict=True)
        header = reader.fieldnames or []
        normalized = [name.strip().lower() for name in header]
        if not REQUIRED_COLUMNS.issubset(normalized) or len(set(normalized)) != len(header):
            raise ValueError(f"{path.name}: encabezado FIRMS inválido")
        fields = make_output_fields(normalized)
        for row in reader:
            if None in row or any(value is None for value in row.values()):
                raise ValueError(f"{path.name}: registro CSV incompleto en línea {reader.line_num}")
            canonical_row = dict(zip(normalized, row.values()))
            try:
                output = transformed_row(canonical_row, normalized, fields)
            except ValueError as exc:
                raise ValueError(f"{path.name}: fecha u hora inválida en línea {reader.line_num}") from exc
            document = mongo_document(product, fingerprint(product, row), output, row)
            document.update(source_kind="archive", source_file=path.name, source_line=reader.line_num)
            documents.append(document)
            read_count += 1
            if len(documents) == BATCH_SIZE:
                insert_count += upsert_documents(collection, documents).upserted_count
                documents.clear()
        if documents:
            insert_count += upsert_documents(collection, documents).upserted_count
    elapsed = monotonic() - started
    LOGGER.info("%s/%s | leídas=%d insertadas=%d existentes=%d segundos=%.2f filas/s=%.2f",
                product, path.name, read_count, insert_count, read_count - insert_count,
                elapsed, read_count / max(elapsed, 0.001))
    return read_count, insert_count


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paths", nargs="*", type=Path, help="Archivos CSV o directorios por producto")
    parser.add_argument("--product", choices=PRODUCTS, help="Producto para archivos fuera de sus carpetas FIRMS")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    load_dotenv(PROJECT_ROOT / ".env")
    paths = args.paths or [ROOT / product for product in PRODUCTS]
    try:
        files = {}
        for path in paths:
            candidates = sorted(path.glob("*.csv")) if path.is_dir() else [path]
            if not candidates:
                raise ValueError(f"No se encontraron CSV en {path}")
            for candidate in candidates:
                product = args.product or candidate.parent.name
                if product not in PRODUCTS or candidate.suffix.lower() != ".csv" or not candidate.is_file():
                    raise ValueError(f"CSV inexistente o producto sin identificar: {candidate}")
                if args.product and candidate.parent.name in PRODUCTS and candidate.parent.name != args.product:
                    raise ValueError(f"{candidate} pertenece a otro producto")
                files[candidate.resolve()] = product
        client, collection, *_ = connect_mongo()
        with client:
            read_count = insert_count = 0
            for path, product in files.items():
                read, inserted = load_csv(collection, path, product)
                read_count += read
                insert_count += inserted
        LOGGER.info("Carga completa | archivos=%d leídas=%d insertadas=%d",
                    len(files), read_count, insert_count)
    except (OSError, ValueError, csv.Error, PyMongoError) as exc:
        LOGGER.error("Carga interrumpida: %s. Vuelve a ejecutar los mismos CSV para recuperar la carga.", exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
