"""Serve the real-time FIRMS globe and a small read-only API over MongoDB.

Routes:
  GET /                 the globe page (viz/static/index.html)
  GET /api/fires?hours  recent NRT detections from firms.events (1-96 h, default 24)
  GET /api/health       Mongo ping

Reads use the read-only ``firms_spark`` account with ``readConcern: majority``
and ``readPreference: secondaryPreferred`` so the globe never loads the primary
that receives ingestion. Responses are cached briefly to bound Mongo load.
"""

from __future__ import annotations

import gzip
import json
import logging
import os
import threading
import time
from datetime import datetime, timedelta, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, quote_plus, urlparse

from dotenv import load_dotenv
from pymongo import MongoClient
from pymongo.errors import PyMongoError

PROJECT_ROOT = Path(__file__).resolve().parents[1]
INDEX_HTML = Path(__file__).resolve().parent / "static" / "index.html"
NRT_PRODUCTS = ["VIIRS_NOAA20_NRT", "VIIRS_NOAA21_NRT"]
MAX_HOURS = 96
CACHE_SECONDS = 30
COLUMNS = ["lat", "lon", "frp", "t", "ing", "sat", "dn", "conf"]
LOGGER = logging.getLogger("firms.globe")


def to_float(value):
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if number == number and abs(number) != float("inf") else None


def epoch(value) -> int | None:
    if not isinstance(value, datetime):
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return int(value.timestamp())


def parse_hours(query: str) -> int:
    raw = parse_qs(query).get("hours", ["24"])[0]
    try:
        hours = int(raw)
    except ValueError:
        hours = 24
    return min(max(hours, 1), MAX_HOURS)


class FireStore:
    """Fetches recent NRT detections and caches each window for a few seconds."""

    def __init__(self, collection):
        self.collection = collection
        self.cache: dict[int, tuple[float, bytes, bytes]] = {}
        self.lock = threading.Lock()

    def fires(self, hours: int) -> tuple[bytes, bytes]:
        """Return the JSON body for the window, plain and gzip-compressed."""
        with self.lock:
            cached = self.cache.get(hours)
            if cached and time.monotonic() - cached[0] < CACHE_SECONDS:
                return cached[1], cached[2]
        body = json.dumps(self.query(hours), separators=(",", ":")).encode("utf-8")
        compressed = gzip.compress(body, compresslevel=5)
        with self.lock:
            self.cache[hours] = (time.monotonic(), body, compressed)
        return body, compressed

    def query(self, hours: int) -> dict:
        started = time.monotonic()
        now = datetime.now(timezone.utc)
        cursor = self.collection.find(
            {"source_product": {"$in": NRT_PRODUCTS}, "acq_datetime_utc": {"$gte": now - timedelta(hours=hours)}},
            {"_id": 0, "latitude": 1, "longitude": 1, "frp": 1, "acq_datetime_utc": 1, "ingested_at": 1,
             "satellite": 1, "daynight": 1, "confidence": 1},
            batch_size=10000,
        )
        rows = []
        for doc in cursor:
            lat, lon = to_float(doc.get("latitude")), to_float(doc.get("longitude"))
            if lat is None or lon is None:
                continue
            frp = to_float(doc.get("frp"))
            rows.append([
                round(lat, 4), round(lon, 4), None if frp is None else round(frp, 2),
                epoch(doc.get("acq_datetime_utc")), epoch(doc.get("ingested_at")),
                str(doc.get("satellite") or "").strip().upper(),
                str(doc.get("daynight") or "").strip().upper(),
                str(doc.get("confidence") or "").strip().lower(),
            ])
        newest_acq = max((row[3] for row in rows if row[3]), default=None)
        newest_ing = max((row[4] for row in rows if row[4]), default=None)
        elapsed = round(time.monotonic() - started, 3)
        LOGGER.info("api/fires hours=%d filas=%d segundos=%.3f", hours, len(rows), elapsed)
        return {
            "generated_at": int(now.timestamp()),
            "hours": hours,
            "products": NRT_PRODUCTS,
            "count": len(rows),
            "newest_acq": newest_acq,
            "newest_ingested": newest_ing,
            "query_seconds": elapsed,
            "columns": COLUMNS,
            "rows": rows,
        }


def make_handler(store: FireStore, client: MongoClient):
    class Handler(BaseHTTPRequestHandler):
        server_version = "FirmsGlobe/1.0"

        def log_message(self, fmt, *args):  # Only method and path; never query secrets (there are none).
            LOGGER.debug("%s %s", self.command, self.path.split("?")[0])

        def send_body(self, status: int, body: bytes, content_type: str, compressed: bytes | None = None):
            encoded = "gzip" in self.headers.get("Accept-Encoding", "") and len(body) > 1024
            if encoded:
                body = compressed if compressed is not None else gzip.compress(body, compresslevel=5)
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            if encoded:
                self.send_header("Content-Encoding", "gzip")
            self.end_headers()
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                LOGGER.debug("El cliente cerró la conexión antes de terminar la respuesta")

        def send_json(self, status: int, payload: dict):
            self.send_body(status, json.dumps(payload).encode("utf-8"), "application/json; charset=utf-8")

        def do_GET(self):  # noqa: N802 (http.server API)
            url = urlparse(self.path)
            if url.path in ("/", "/index.html"):
                self.send_body(HTTPStatus.OK, INDEX_HTML.read_bytes(), "text/html; charset=utf-8")
            elif url.path == "/api/fires":
                try:
                    body, compressed = store.fires(parse_hours(url.query))
                except PyMongoError as exc:
                    LOGGER.warning("Mongo no disponible: %s", type(exc).__name__)
                    self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "MongoDB no disponible"})
                    return
                self.send_body(HTTPStatus.OK, body, "application/json; charset=utf-8", compressed)
            elif url.path == "/api/health":
                try:
                    client.admin.command("ping")
                except PyMongoError:
                    self.send_json(HTTPStatus.SERVICE_UNAVAILABLE, {"mongo": "down"})
                    return
                self.send_json(HTTPStatus.OK, {"mongo": "ok"})
            else:
                self.send_json(HTTPStatus.NOT_FOUND, {"error": "no encontrado"})

    return Handler


def connect() -> tuple[MongoClient, object]:
    load_dotenv(PROJECT_ROOT / ".env")
    password = os.getenv("MONGO_SPARK_PASSWORD", "")
    if not password:
        raise SystemExit("Define MONGO_SPARK_PASSWORD (scripts/prepare-env.sh).")
    database = os.getenv("MONGO_DATABASE", "firms").strip() or "firms"
    host = os.getenv("MONGO_HOST", "127.0.0.1").strip()
    port = int(os.getenv("MONGO_PORT", "27017"))
    client = MongoClient(
        f"mongodb://firms_spark:{quote_plus(password)}@{host}:{port}/?authSource={quote_plus(database)}"
        "&readConcernLevel=majority&readPreference=secondaryPreferred",
        serverSelectionTimeoutMS=5000, connectTimeoutMS=5000,
    )
    return client, client[database][os.getenv("MONGO_COLLECTION", "events").strip() or "events"]


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    client, collection = connect()
    bind = os.getenv("GLOBE_BIND", "127.0.0.1")
    port = int(os.getenv("GLOBE_PORT", "8090"))
    server = ThreadingHTTPServer((bind, port), make_handler(FireStore(collection), client))
    LOGGER.info("Globo en http://%s:%d", "127.0.0.1" if bind == "0.0.0.0" else bind, port)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        client.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
