"""Download FIRMS VIIRS standard-processing (SP) CSVs from the Area API in 5-day blocks.

Files land in ``data/raw/firms/<PRODUCT>/<start>_<end>.csv`` (the layout read by
``etl.load_history``). Existing files are skipped, so an interrupted download
can simply be re-run. The MAP_KEY is read from ``.env`` and never logged.
"""

from __future__ import annotations

import argparse
import logging
import os
import time
from datetime import date, timedelta
from pathlib import Path

import httpx
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_ROOT = PROJECT_ROOT / "data" / "raw" / "firms"
API_ROOT = "https://firms.modaps.eosdis.nasa.gov/api/area/csv"
BLOCK_DAYS = 5  # Máximo permitido por la API Area.
TRANSACTION_WINDOW_SECONDS = 610
# Periodos analizados en el proyecto: NOAA-20 abril 2018 y la temporada 2023 de NOAA-21.
DEFAULT_RANGES = {
    "VIIRS_NOAA20_SP": (date(2018, 4, 1), date(2018, 4, 20)),
    "VIIRS_NOAA21_SP": (date(2023, 3, 1), date(2023, 7, 18)),
}
EXPECTED_HEADER = "latitude,longitude,bright_ti4"
LOGGER = logging.getLogger("firms.download_history")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--product", choices=sorted(DEFAULT_RANGES), action="append",
                        help="Producto a descargar (por defecto, ambos).")
    parser.add_argument("--start", type=date.fromisoformat, help="Fecha inicial (YYYY-MM-DD).")
    parser.add_argument("--end", type=date.fromisoformat, help="Fecha final inclusiva (YYYY-MM-DD).")
    parser.add_argument("--area", default="world", help="world o west,south,east,north.")
    return parser.parse_args()


def blocks(start: date, end: date):
    current = start
    while current <= end:
        last = min(current + timedelta(days=BLOCK_DAYS - 1), end)
        yield current, last
        current = last + timedelta(days=1)


def download_block(client: httpx.Client, map_key: str, product: str, area: str, start: date, end: date) -> int:
    target = RAW_ROOT / product / f"{start}_{end}.csv"
    if target.exists() and target.stat().st_size > 0:
        LOGGER.info("%s %s: ya existe, se omite", product, target.name)
        return 0
    target.parent.mkdir(parents=True, exist_ok=True)
    days = (end - start).days + 1
    url = f"{API_ROOT}/{map_key}/{product}/{area}/{days}/{start}"
    attempt = 0
    while attempt < 5:
        attempt += 1
        try:
            response = client.get(url)
        except httpx.TransportError as exc:
            LOGGER.warning("%s %s: error de red (%s), intento %d", product, target.name, type(exc).__name__, attempt)
            time.sleep(attempt * 5)
            continue
        if response.status_code == 200 and response.text.startswith(EXPECTED_HEADER):
            partial = target.with_suffix(".csv.part")
            partial.write_text(response.text, "utf-8")
            partial.rename(target)
            rows = response.text.count("\n") - 1
            LOGGER.info("%s %s: %d filas", product, target.name, rows)
            return rows
        if "transaction limit" in response.text.lower():
            # FIRMS charges world queries by volume (~250 of 5,000 transactions per
            # 5-day block) and resets the budget every 10 minutes.
            LOGGER.info("%s %s: límite de transacciones de FIRMS; se espera 10 min", product, target.name)
            time.sleep(TRANSACTION_WINDOW_SECONDS)
            attempt -= 1
            continue
        # Never echo the URL or body: both can contain the MAP_KEY.
        LOGGER.warning("%s %s: HTTP %d, intento %d", product, target.name, response.status_code, attempt)
        time.sleep(attempt * 10)
    raise SystemExit(f"No se pudo descargar {product} {target.name}.")


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    args = parse_args()
    load_dotenv(PROJECT_ROOT / ".env")
    map_key = os.getenv("MAP_KEY", "").strip()
    if not map_key or map_key == "replace-with-your-firms-map-key":
        LOGGER.error("Define MAP_KEY en .env.")
        return 2
    total = 0
    with httpx.Client(timeout=httpx.Timeout(30, read=600), follow_redirects=True) as client:
        for product in args.product or sorted(DEFAULT_RANGES):
            start, end = DEFAULT_RANGES[product]
            start, end = args.start or start, args.end or end
            for block_start, block_end in blocks(start, end):
                total += download_block(client, map_key, product, args.area, block_start, block_end)
    LOGGER.info("Descarga completa: %d filas nuevas", total)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
