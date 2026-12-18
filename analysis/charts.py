"""Download the analytical results from MinIO and render the project charts.

Writes ``docs/resultados/<consulta>.csv`` and ``assets/charts/*.png``.
Use ``--offline`` to re-render from the CSVs already in ``docs/resultados``.
"""

from __future__ import annotations

import argparse
import io
import os
import sys
import zipfile
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from dotenv import load_dotenv  # noqa: E402
from matplotlib.colors import LinearSegmentedColormap, LogNorm  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RESULTS_DIR = PROJECT_ROOT / "docs" / "resultados"
CHARTS_DIR = PROJECT_ROOT / "assets" / "charts"
ADMIN0_ZIP = PROJECT_ROOT / "data" / "static" / "ne_10m_admin_0_countries.zip"
QUERIES = ("q1_ranking_paises", "q2_canada_2023", "q3_persistencia", "q3_persistencia_biomas",
           "q4_dia_noche_bioma", "q5_anomalias")

# Paleta categórica de referencia (orden fijo) y textos.
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
TEXT, TEXT_2, GRID, SURFACE = "#191919", "#666666", "#e6e6e6", "#ffffff"
OTHER = "#9c9c9c"
FIRE_RAMP = LinearSegmentedColormap.from_list("fuego", ["#fde3d3", "#f9a36f", "#f47230", "#c4500f", "#6e2a06"])
FOOTER = ("Fuente: NASA FIRMS, VIIRS NOAA-20/NOAA-21 (SP y NRT). Una detección es un píxel de 375 m con "
          "anomalía térmica; no equivale a un incendio distinto.")

plt.rcParams.update({
    "figure.facecolor": SURFACE, "axes.facecolor": SURFACE, "savefig.facecolor": SURFACE,
    "font.family": "DejaVu Sans", "font.size": 10, "text.color": TEXT,
    "axes.edgecolor": GRID, "axes.labelcolor": TEXT_2, "axes.titlecolor": TEXT,
    "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True,
    "grid.color": GRID, "grid.linewidth": 0.8, "axes.axisbelow": True,
    "xtick.color": TEXT_2, "ytick.color": TEXT_2, "legend.frameon": False,
})


SHORT_NAMES = {
    "United States of America": "Estados Unidos",
    "Dem. Rep. Congo": "R. D. del Congo",
    "Central African Rep.": "Rep. Centroafricana",
}


def s3_client():
    import boto3

    load_dotenv(PROJECT_ROOT / ".env")
    return boto3.client(
        "s3", endpoint_url=f"http://127.0.0.1:{os.getenv('MINIO_API_PORT', '9000')}",
        aws_access_key_id="firms-spark", aws_secret_access_key=os.environ["MINIO_SPARK_PASSWORD"],
        region_name="us-east-1",
    )


def latest_version(client, bucket: str, layer: str) -> str:
    paginator = client.get_paginator("list_objects_v2")
    versions = set()
    for page in paginator.paginate(Bucket=bucket, Prefix=f"{layer}/"):
        for item in page.get("Contents", []):
            parts = item["Key"].split("/")
            if len(parts) == 4 and parts[2] == "manifest" and parts[3] == "_SUCCESS":
                versions.add(parts[1])
    if not versions:
        raise SystemExit(f"No hay versiones publicadas en {layer}/.")
    return max(versions)


def download_results(client, bucket: str, version: str) -> None:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    for name in QUERIES:
        listing = client.list_objects_v2(Bucket=bucket, Prefix=f"results/{version}/{name}/csv/")
        parts = [item["Key"] for item in listing.get("Contents", []) if item["Key"].endswith(".csv")]
        if not parts:
            raise SystemExit(f"Falta results/{version}/{name}/csv/")
        body = client.get_object(Bucket=bucket, Key=parts[0])["Body"].read()
        (RESULTS_DIR / f"{name}.csv").write_bytes(body)
    (RESULTS_DIR / "VERSION").write_text(version + "\n", "utf-8")


def cell_totals(client, bucket: str, version: str) -> pd.DataFrame:
    """FRP and detections per cell over the whole gold version (for the hero map)."""
    import pyarrow.dataset as ds
    from pyarrow import fs

    load_dotenv(PROJECT_ROOT / ".env")
    s3 = fs.S3FileSystem(access_key="firms-spark", secret_key=os.environ["MINIO_SPARK_PASSWORD"],
                         endpoint_override=f"127.0.0.1:{os.getenv('MINIO_API_PORT', '9000')}",
                         scheme="http", region="us-east-1")
    dataset = ds.dataset(f"{bucket}/gold/{version}/daily_cell_activity", filesystem=s3,
                         format="parquet", partitioning="hive")
    table = dataset.to_table(columns=["cell_lat", "cell_lon", "detections", "frp_sum_mw"])
    frame = table.to_pandas()
    totals = frame.groupby(["cell_lat", "cell_lon"], as_index=False).sum()
    totals.to_csv(RESULTS_DIR / "mapa_celdas.csv", index=False)
    return totals


def finish(fig, name: str, title: str, subtitle: str) -> None:
    fig.suptitle(title, x=0.01, y=0.995, ha="left", va="top", fontsize=15, fontweight="bold")
    fig.text(0.01, 0.945, subtitle, ha="left", va="top", fontsize=10.5, color=TEXT_2)
    fig.text(0.01, 0.008, FOOTER, ha="left", va="bottom", fontsize=8, color=TEXT_2)
    CHARTS_DIR.mkdir(parents=True, exist_ok=True)
    fig.savefig(CHARTS_DIR / f"{name}.png", dpi=150)
    plt.close(fig)
    print(f"assets/charts/{name}.png")


def read(name: str) -> pd.DataFrame:
    return pd.read_csv(RESULTS_DIR / f"{name}.csv")


def chart_map(totals: pd.DataFrame) -> None:
    fig, ax = plt.subplots(figsize=(14, 7.6))
    fig.subplots_adjust(left=0.02, right=0.93, top=0.88, bottom=0.06)
    if ADMIN0_ZIP.exists():
        import geopandas as gpd

        with zipfile.ZipFile(ADMIN0_ZIP) as archive:
            shp = next(name for name in archive.namelist() if name.endswith(".shp"))
        world = gpd.read_file(f"zip://{ADMIN0_ZIP}!{shp}", columns=["NAME"], engine="pyogrio")
        world.plot(ax=ax, color="#f5f5f5", edgecolor="#cfcfcf", linewidth=0.3, zorder=1)
    totals = totals[totals["frp_sum_mw"] > 0].sort_values("frp_sum_mw")
    points = ax.scatter(totals["cell_lon"], totals["cell_lat"], c=totals["frp_sum_mw"], s=0.6,
                        cmap=FIRE_RAMP, norm=LogNorm(vmin=max(1, totals["frp_sum_mw"].quantile(0.05)),
                                                     vmax=totals["frp_sum_mw"].quantile(0.999)),
                        linewidths=0, zorder=2, rasterized=True)
    ax.set_xlim(-180, 180)
    ax.set_ylim(-60, 85)
    ax.set_aspect("equal")
    ax.axis("off")
    bar = fig.colorbar(points, ax=ax, fraction=0.025, pad=0.01)
    bar.set_label("FRP acumulado por celda de 0.1° (MW, escala log)", color=TEXT_2)
    bar.outline.set_visible(False)
    finish(fig, "00_mapa_frp_mundial", "Dónde se concentra la energía del fuego",
           f"{len(totals):,} celdas de 0.1° con actividad de vegetación; color = potencia radiativa (FRP) acumulada")


def chart_q1(frame: pd.DataFrame) -> None:
    months = sorted(frame["acq_month"].unique())
    columns = min(4, len(months))
    rows = int(np.ceil(len(months) / columns))
    fig, axes = plt.subplots(rows, columns, figsize=(4.2 * columns, 3.6 * rows + 1.2), squeeze=False)
    fig.subplots_adjust(left=0.08, right=0.98, top=0.84 if rows > 1 else 0.78, bottom=0.08, wspace=0.75, hspace=0.45)
    for ax, month in zip(axes.flat, months):
        data = frame[frame["acq_month"] == month].sort_values("rank_detections", ascending=False)
        positions = np.arange(len(data))
        ax.barh(positions, data["share_detections_pct"], color=SERIES[0], height=0.62)
        ax.set_yticks(positions, [SHORT_NAMES.get(name, name) for name in data["country_name"]])
        for y, value in enumerate(data["share_detections_pct"]):
            ax.text(value, y, f" {value:.1f}%", va="center", fontsize=8, color=TEXT)
        ax.set_title(month, loc="left", fontsize=11, fontweight="bold")
        ax.grid(axis="y", visible=False)
        ax.set_xlim(0, data["share_detections_pct"].max() * 1.35)
        ax.tick_params(axis="y", labelsize=8.5)
        ax.set_xlabel("% de detecciones del mes", fontsize=8.5)
    for ax in list(axes.flat)[len(months):]:
        ax.set_visible(False)
    finish(fig, "q1_ranking_paises", "Q1 · Los 10 países con más detecciones de vegetación por mes",
           "Participación en el total mundial del mes; el ranking cambia con la estación de cada hemisferio")


def chart_q2(frame: pd.DataFrame) -> None:
    frame["week_start"] = pd.to_datetime(frame["week_start"])
    totals = frame.groupby("admin1_name")["frp_total_mw"].sum().sort_values(ascending=False)
    top = list(totals.index[:4])
    frame["series"] = frame["admin1_name"].where(frame["admin1_name"].isin(top), "Otras provincias")
    weekly = frame.groupby(["series", "week_start"], as_index=False)["frp_total_mw"].sum()
    fig, ax = plt.subplots(figsize=(13, 6.4))
    fig.subplots_adjust(left=0.08, right=0.97, top=0.84, bottom=0.12)
    for index, name in enumerate(top + ["Otras provincias"]):
        data = weekly[weekly["series"] == name]
        color = SERIES[index] if name != "Otras provincias" else OTHER
        ax.plot(data["week_start"], data["frp_total_mw"] / 1000, color=color, linewidth=2, label=name)
        peak = data.loc[data["frp_total_mw"].idxmax()]
        ax.scatter([peak["week_start"]], [peak["frp_total_mw"] / 1000], s=40, color=color,
                   edgecolor=SURFACE, linewidth=1.5, zorder=3)
    ax.set_ylabel("FRP semanal (GW)")
    ax.set_xlabel("Semana (inicio, UTC)")
    ax.legend(loc="upper left", fontsize=9)
    peaks = frame[frame["is_peak_week"] == True]  # noqa: E712
    best = peaks.sort_values("frp_total_mw", ascending=False).iloc[0]
    finish(fig, "q2_canada_2023", "Q2 · Temporada de incendios de Canadá, 1 de marzo – 16 de julio de 2023",
           f"FRP semanal por provincia (punto = semana pico). Mayor pico provincial: {best['admin1_name']}, "
           f"semana del {best['week_start']:%d %b}, {best['frp_total_mw'] / 1000:,.0f} GW")


def chart_q3(streaks: pd.DataFrame, biomes: pd.DataFrame) -> None:
    data = streaks.sort_values("rank", ascending=False).head(25)
    labels = [f"{row.region_label} · {row.admin1_name if isinstance(row.admin1_name, str) else '—'} "
              f"({row.cell_lat:.1f}, {row.cell_lon:.1f})" for row in data.itertuples()]
    fig, ax = plt.subplots(figsize=(12, 9))
    fig.subplots_adjust(left=0.36, right=0.95, top=0.88, bottom=0.08)
    positions = np.arange(len(data))
    ax.barh(positions, data["streak_days"], color=SERIES[0], height=0.62)
    ax.set_yticks(positions, labels)
    for y, row in enumerate(data.itertuples()):
        ax.text(row.streak_days, y, f" {row.streak_days} d · {row.start_date} → {row.end_date}",
                va="center", fontsize=7.5, color=TEXT_2)
    ax.set_xlim(0, data["streak_days"].max() * 1.45)
    ax.grid(axis="y", visible=False)
    ax.tick_params(axis="y", labelsize=8)
    ax.set_xlabel("Días consecutivos con detecciones en la misma celda de 0.1° (~11 km)")
    finish(fig, "q3_persistencia", "Q3 · Los focos más persistentes",
           "Las 25 rachas más largas de actividad diaria continua (gaps-and-islands por celda)")

    data = biomes.sort_values("mean_streak_days")
    fig, ax = plt.subplots(figsize=(12, 6.5))
    fig.subplots_adjust(left=0.42, right=0.95, top=0.84, bottom=0.12)
    positions = np.arange(len(data))
    ax.barh(positions, data["mean_streak_days"], color=SERIES[0], height=0.62)
    ax.set_yticks(positions, data["biome_name"])
    for y, row in enumerate(data.itertuples()):
        ax.text(row.mean_streak_days, y, f" {row.mean_streak_days:.2f} d (máx. {row.max_streak_days})",
                va="center", fontsize=8, color=TEXT_2)
    ax.set_xlim(0, data["mean_streak_days"].max() * 1.4)
    ax.grid(axis="y", visible=False)
    ax.set_xlabel("Duración media de racha (días)")
    finish(fig, "q3_persistencia_biomas", "Q3 · Persistencia media de los focos por bioma",
           "Duración media y máxima de las rachas de días consecutivos con actividad")


def chart_q4(frame: pd.DataFrame) -> None:
    data = frame.sort_values("day_frp_p50")
    fig, ax = plt.subplots(figsize=(12, 6.8))
    fig.subplots_adjust(left=0.42, right=0.95, top=0.84, bottom=0.12)
    y = np.arange(len(data))
    ax.hlines(y, data["day_frp_p50"], data["night_frp_p50"], color=GRID, linewidth=2, zorder=1)
    ax.scatter(data["day_frp_p50"], y, s=64, color=SERIES[0], label="Día · mediana de FRP", zorder=2,
               edgecolor=SURFACE, linewidth=1.5)
    ax.scatter(data["night_frp_p50"], y, s=64, color=SERIES[1], label="Noche · mediana de FRP", zorder=2,
               edgecolor=SURFACE, linewidth=1.5)
    for index, row in enumerate(data.itertuples()):
        ax.text(max(row.day_frp_p50, row.night_frp_p50) * 1.04, index,
                f" {row.night_share_pct:.0f}% nocturnas", va="center", fontsize=8, color=TEXT_2)
    ax.set_yticks(y, data["biome_name"], fontsize=8.5)
    ax.set_xlabel("FRP mediana por detección (MW)")
    ax.set_xlim(0, max(data["day_frp_p50"].max(), data["night_frp_p50"].max()) * 1.35)
    ax.grid(axis="y", visible=False)
    ax.legend(loc="lower right", fontsize=9)
    finish(fig, "q4_dia_noche_bioma", "Q4 · El fuego de día y de noche según el bioma",
           "Mediana de potencia radiativa por detección diurna y nocturna, y proporción de detecciones nocturnas")


def chart_q5(frame: pd.DataFrame) -> None:
    data = frame.head(15).iloc[::-1]
    labels = [f"{row.country_name} · {row.acq_date}" for row in data.itertuples()]
    fig, ax = plt.subplots(figsize=(12, 7))
    fig.subplots_adjust(left=0.3, right=0.95, top=0.84, bottom=0.12)
    y = np.arange(len(data))
    ax.hlines(y, 1, data["z_score"], color=SERIES[0], linewidth=2)
    ax.scatter(data["z_score"], y, s=64, color=SERIES[0], edgecolor=SURFACE, linewidth=1.5, zorder=3)
    for index, row in enumerate(data.itertuples()):
        ax.text(row.z_score * 1.08, index, f"z={row.z_score:,.1f} · {row.ratio_vs_baseline:.1f}× la línea base",
                va="center", fontsize=8, color=TEXT_2)
    ax.axvline(3, color=TEXT_2, linewidth=1, linestyle=(0, (4, 3)))
    ax.text(3, len(data) - 0.4, " umbral z = 3", fontsize=8, color=TEXT_2)
    ax.set_yticks(y, labels, fontsize=8.5)
    ax.set_xscale("log")
    ax.set_xlim(1, data["z_score"].max() * 12)
    ax.grid(axis="y", visible=False)
    ax.set_xlabel("z-score del FRP diario frente a los 14 días previos con datos (escala log)")
    finish(fig, "q5_anomalias", "Q5 · Días anómalos: cuando un país se sale de su propia línea base",
           f"{len(frame)} días país con z ≥ 3; se muestran los 15 mayores")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--offline", action="store_true", help="No descarga; usa docs/resultados.")
    args = parser.parse_args()
    if not args.offline:
        client = s3_client()
        bucket = os.getenv("ANALYTICS_BUCKET", "firms-analytics")
        version = latest_version(client, bucket, "results")
        download_results(client, bucket, version)
        totals = cell_totals(client, bucket, version)
        print(f"Resultados de la versión {version} en docs/resultados/")
    else:
        totals = pd.read_csv(RESULTS_DIR / "mapa_celdas.csv")
    chart_map(totals)
    chart_q1(read("q1_ranking_paises"))
    chart_q2(read("q2_canada_2023"))
    chart_q3(read("q3_persistencia"), read("q3_persistencia_biomas"))
    chart_q4(read("q4_dia_noche_bioma"))
    chart_q5(read("q5_anomalias"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
