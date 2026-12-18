"""Build the 0.1 degree geographic reference grid and publish it to MinIO.

Each land (or near-coast) cell receives a country, continent, first-level
subdivision, biome and ecoregion. Spark joins detections to this table by
``cell_id`` instead of testing millions of points against polygons.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import sys
import warnings
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import geopandas as gpd
import httpx
import numpy as np
import pandas as pd
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from etl.firms_common import CELL_SIZE_DEGREES, LAT_CELLS, LON_CELLS  # noqa: E402

STATIC_ROOT = PROJECT_ROOT / "data" / "static"
OUTPUT_PATH = PROJECT_ROOT / "data" / "reference" / "grid_0p1.parquet"
SOURCES = {
    "admin0": {
        "url": "https://naciscdn.org/naturalearth/10m/cultural/ne_10m_admin_0_countries.zip",
        "name": "Natural Earth 1:10m Admin 0 – Countries (v5.1)",
        "license": "Dominio público (Natural Earth)",
    },
    "admin1": {
        "url": "https://naciscdn.org/naturalearth/10m/cultural/ne_10m_admin_1_states_provinces.zip",
        "name": "Natural Earth 1:10m Admin 1 – States, Provinces (v5.1)",
        "license": "Dominio público (Natural Earth)",
    },
    "ecoregions": {
        "url": "https://storage.googleapis.com/teow2016/Ecoregions2017.zip",
        "name": "RESOLVE Ecoregions 2017 (Dinerstein et al., BioScience 2017)",
        "license": "CC-BY 4.0",
    },
}
COLUMNS = [
    "cell_id", "cell_lat", "cell_lon", "country_iso3", "country_name", "continent",
    "admin1_name", "biome_name", "ecoregion_name", "assignment",
]
BAND_ROWS = 100  # 10 degrees of latitude per block bounds memory use.
LOGGER = logging.getLogger("firms.reference")

warnings.filterwarnings("ignore", message=".*Geometry is in a geographic CRS.*")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for key in SOURCES:
        parser.add_argument(f"--{key}", type=Path, help=f"Ruta local alternativa para {key} (.zip o .shp).")
    parser.add_argument("--no-upload", action="store_true", help="Solo genera el Parquet local.")
    return parser.parse_args()


def download(key: str) -> Path:
    url = SOURCES[key]["url"]
    target = STATIC_ROOT / Path(url).name
    if target.exists() and target.stat().st_size > 0:
        LOGGER.info("Caché: %s", target.name)
        return target
    STATIC_ROOT.mkdir(parents=True, exist_ok=True)
    partial = target.with_suffix(target.suffix + ".part")
    LOGGER.info("Descargando %s", url)
    with httpx.stream("GET", url, follow_redirects=True, timeout=httpx.Timeout(60, read=300),
                      headers={"User-Agent": "firms-reference-builder"}) as response:
        response.raise_for_status()
        with partial.open("wb") as output:
            for chunk in response.iter_bytes(1 << 20):
                output.write(chunk)
    partial.rename(target)
    return target


def read_layer(path: Path, columns: list[str]) -> gpd.GeoDataFrame:
    if path.suffix == ".zip":
        with zipfile.ZipFile(path) as archive:
            shapefile = next(name for name in archive.namelist() if name.endswith(".shp"))
        source = f"zip://{path}!{shapefile}"
    else:
        source = str(path)
    layer = gpd.read_file(source, columns=columns, engine="pyogrio")
    layer = layer.to_crs("EPSG:4326") if layer.crs and layer.crs.to_epsg() != 4326 else layer
    layer = layer[layer.geometry.notna() & ~layer.geometry.is_empty].reset_index(drop=True)
    layer["geometry"] = layer.geometry.make_valid()
    return layer


def cell_centers(cell_ids: np.ndarray) -> gpd.GeoDataFrame:
    lat_index, lon_index = np.divmod(cell_ids, LON_CELLS)
    lats = -90 + (lat_index + 0.5) * CELL_SIZE_DEGREES
    lons = -180 + (lon_index + 0.5) * CELL_SIZE_DEGREES
    return gpd.GeoDataFrame(
        {"cell_id": cell_ids, "cell_lat": np.round(lats, 2), "cell_lon": np.round(lons, 2)},
        geometry=gpd.points_from_xy(lons, lats), crs="EPSG:4326",
    )


def first_match(points: gpd.GeoDataFrame, polygons: gpd.GeoDataFrame, how: str, max_distance=None) -> pd.DataFrame:
    """Join points to polygons and keep a deterministic single match per cell."""
    if how == "within":
        joined = gpd.sjoin(points, polygons, how="inner", predicate="within")
    else:
        joined = gpd.sjoin_nearest(points, polygons, how="inner", max_distance=max_distance)
    joined = joined.sort_values(["cell_id", "index_right"]).drop_duplicates("cell_id")
    return pd.DataFrame(joined.drop(columns=["geometry", "index_right"]))


def assign(points: gpd.GeoDataFrame, polygons: gpd.GeoDataFrame, max_distance: float) -> pd.DataFrame:
    inside = first_match(points, polygons, "within")
    missing = points[~points["cell_id"].isin(inside["cell_id"])]
    near = first_match(missing, polygons, "nearest", max_distance) if len(missing) else inside.iloc[:0]
    return pd.concat([inside, near], ignore_index=True)


def build(paths: dict[str, Path]) -> pd.DataFrame:
    admin0 = read_layer(paths["admin0"], ["ADM0_A3", "ISO_A3_EH", "NAME", "CONTINENT"])
    admin0["country_iso3"] = admin0["ISO_A3_EH"].where(admin0["ISO_A3_EH"] != "-99", admin0["ADM0_A3"])
    admin0 = admin0.rename(columns={"NAME": "country_name", "CONTINENT": "continent"})[
        ["country_iso3", "country_name", "continent", "geometry"]]
    admin1 = read_layer(paths["admin1"], ["name"]).rename(columns={"name": "admin1_name"})
    ecoregions = read_layer(paths["ecoregions"], ["ECO_NAME", "BIOME_NAME"]).rename(
        columns={"ECO_NAME": "ecoregion_name", "BIOME_NAME": "biome_name"})
    ecoregions = ecoregions[ecoregions["biome_name"].notna() & (ecoregions["biome_name"] != "N/A")]
    LOGGER.info("Capas: %d países, %d subdivisiones, %d ecorregiones", len(admin0), len(admin1), len(ecoregions))

    # 1. Countries by centre containment, one latitude band at a time.
    land = np.zeros((LAT_CELLS, LON_CELLS), dtype=bool)
    country_parts = []
    for start in range(0, LAT_CELLS, BAND_ROWS):
        rows = np.arange(start, min(start + BAND_ROWS, LAT_CELLS))
        ids = (rows[:, None] * LON_CELLS + np.arange(LON_CELLS)[None, :]).ravel()
        matched = first_match(cell_centers(ids), admin0, "within")
        matched["assignment"] = "centroide"
        country_parts.append(matched)
        land.flat[matched["cell_id"].to_numpy()] = True
        LOGGER.info("Banda %5.1f°..%5.1f°: %d celdas terrestres", -90 + start / 10, -90 + rows[-1] / 10 + 0.1, len(matched))
    countries = pd.concat(country_parts, ignore_index=True)

    # 2. Coastal or border cells: only unmatched neighbours of land cells.
    neighbours = np.zeros_like(land)
    for d_lat in (-1, 0, 1):
        for d_lon in (-1, 0, 1):
            shifted = np.roll(land, d_lon, axis=1)
            if d_lat > 0:
                shifted = np.vstack([np.zeros((d_lat, LON_CELLS), bool), shifted[:-d_lat]])
            elif d_lat < 0:
                shifted = np.vstack([shifted[-d_lat:], np.zeros((-d_lat, LON_CELLS), bool)])
            neighbours |= shifted
    coastal_ids = np.flatnonzero(neighbours & ~land)
    coastal = first_match(cell_centers(coastal_ids), admin0, "nearest", CELL_SIZE_DEGREES)
    coastal["assignment"] = "cercania"
    LOGGER.info("Celdas costeras asignadas por cercanía: %d de %d candidatas", len(coastal), len(coastal_ids))
    grid = pd.concat([countries, coastal], ignore_index=True).sort_values("cell_id").reset_index(drop=True)

    # 3. Subdivision and biome for every assigned cell, nearest as fallback.
    points = cell_centers(grid["cell_id"].to_numpy())
    admin1_match = assign(points, admin1, 2 * CELL_SIZE_DEGREES)[["cell_id", "admin1_name"]]
    eco_match = assign(points, ecoregions, 2 * CELL_SIZE_DEGREES)[["cell_id", "biome_name", "ecoregion_name"]]
    grid = grid.merge(admin1_match, on="cell_id", how="left").merge(eco_match, on="cell_id", how="left")
    grid["cell_id"] = grid["cell_id"].astype("int64")
    return grid[COLUMNS].sort_values("cell_id").reset_index(drop=True)


def report(grid: pd.DataFrame) -> dict:
    summary = {
        "cells": int(len(grid)),
        "cells_by_assignment": grid["assignment"].value_counts().to_dict(),
        "cells_by_continent": grid["continent"].value_counts().to_dict(),
        "cells_without_admin1": int(grid["admin1_name"].isna().sum()),
        "cells_without_biome": int(grid["biome_name"].isna().sum()),
    }
    LOGGER.info("Resumen: %s", json.dumps(summary, ensure_ascii=False))
    return summary


def upload(grid_path: Path, metadata: dict) -> None:
    import boto3

    load_dotenv(PROJECT_ROOT / ".env")
    client = boto3.client(
        "s3",
        endpoint_url=f"http://127.0.0.1:{os.getenv('MINIO_API_PORT', '9000')}",
        aws_access_key_id="firms-spark",
        aws_secret_access_key=os.environ["MINIO_SPARK_PASSWORD"],
        region_name="us-east-1",
    )
    bucket = os.getenv("ANALYTICS_BUCKET", "firms-analytics")
    client.upload_file(str(grid_path), bucket, "reference/grid_0p1/part-00000.parquet")
    client.put_object(Bucket=bucket, Key="reference/metadata.json",
                      Body=json.dumps(metadata, ensure_ascii=False, indent=2).encode("utf-8"),
                      ContentType="application/json")
    LOGGER.info("Publicado en s3://%s/reference/grid_0p1/ y reference/metadata.json", bucket)


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args()
    paths = {key: getattr(args, key) or download(key) for key in SOURCES}
    grid = build(paths)
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    grid.to_parquet(OUTPUT_PATH, index=False)
    digest = hashlib.sha256(pd.util.hash_pandas_object(grid, index=False).values.tobytes()).hexdigest()
    metadata = {
        "built_at_utc": datetime.now(timezone.utc).isoformat(),
        "cell_size_degrees": CELL_SIZE_DEGREES,
        "cell_id": "floor((lat + 90) * 10) * 3600 + floor((lon + 180) * 10)",
        "content_sha256": digest,
        "sources": {key: {k: v for k, v in SOURCES[key].items()} | {"file": Path(paths[key]).name}
                    for key in SOURCES},
        **report(grid),
    }
    (OUTPUT_PATH.parent / "metadata.json").write_text(json.dumps(metadata, ensure_ascii=False, indent=2), "utf-8")
    LOGGER.info("Referencia local: %s (sha256 contenido %s)", OUTPUT_PATH, digest[:12])
    if not args.no_upload:
        upload(OUTPUT_PATH, metadata)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
