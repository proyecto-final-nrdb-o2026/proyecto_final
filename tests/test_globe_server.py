import gzip
import json
import threading
import unittest
import urllib.request
from datetime import datetime, timezone
from http.server import ThreadingHTTPServer

from viz.globe_server import NRT_PRODUCTS, FireStore, make_handler, parse_hours, to_float


class FakeCollection:
    def __init__(self, docs):
        self.docs = docs
        self.calls = []

    def find(self, query, projection, batch_size):
        self.calls.append(query)
        return iter(self.docs)


class FakeClient:
    class admin:  # noqa: N801 (mimics pymongo's attribute)
        @staticmethod
        def command(name):
            return {"ok": 1}


DOCS = [
    {"latitude": "52.76651", "longitude": "-75.37371", "frp": "1432.38", "satellite": "N21", "daynight": "D",
     "confidence": "l", "acq_datetime_utc": datetime(2026, 12, 18, 7, 0, tzinfo=timezone.utc),
     "ingested_at": datetime(2026, 12, 18, 8, 0)},
    {"latitude": "bad", "longitude": "10", "frp": "1"},
    {"latitude": "1.5", "longitude": "2.5", "frp": "nan", "satellite": " n20 ", "daynight": "n", "confidence": "N"},
]


class GlobeServerTest(unittest.TestCase):
    def test_parse_hours_clamps_and_defaults(self):
        self.assertEqual(parse_hours(""), 24)
        self.assertEqual(parse_hours("hours=6"), 6)
        self.assertEqual(parse_hours("hours=0"), 1)
        self.assertEqual(parse_hours("hours=999"), 96)
        self.assertEqual(parse_hours("hours=abc"), 24)

    def test_to_float_rejects_invalid_values(self):
        self.assertEqual(to_float("3.5"), 3.5)
        self.assertIsNone(to_float("nan"))
        self.assertIsNone(to_float("inf"))
        self.assertIsNone(to_float(None))

    def test_query_filters_nrt_window_and_normalizes_rows(self):
        collection = FakeCollection(DOCS)
        payload = FireStore(collection).query(6)
        query = collection.calls[0]
        self.assertEqual(query["source_product"], {"$in": NRT_PRODUCTS})
        self.assertIn("$gte", query["acq_datetime_utc"])
        self.assertEqual(payload["count"], 2)  # row with an invalid latitude is skipped
        first, second = payload["rows"]
        self.assertEqual(first[:3], [52.7665, -75.3737, 1432.38])
        self.assertEqual(first[5:], ["N21", "D", "l"])
        self.assertEqual(first[4], int(datetime(2026, 12, 18, 8, 0, tzinfo=timezone.utc).timestamp()))
        self.assertIsNone(second[2])  # NaN FRP becomes null
        self.assertEqual(second[5:], ["N20", "N", "n"])
        self.assertEqual(payload["newest_acq"], first[3])

    def test_responses_are_cached(self):
        collection = FakeCollection(DOCS)
        store = FireStore(collection)
        self.assertEqual(store.fires(24), store.fires(24))
        self.assertEqual(len(collection.calls), 1)

    def test_http_routes(self):
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(FireStore(FakeCollection(DOCS)), FakeClient()))
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{server.server_address[1]}"
        try:
            with urllib.request.urlopen(f"{base}/") as response:
                self.assertIn(b"globe.gl", response.read())
            request = urllib.request.Request(f"{base}/api/fires?hours=12", headers={"Accept-Encoding": "gzip"})
            with urllib.request.urlopen(request) as response:
                body = response.read()
                if response.headers.get("Content-Encoding") == "gzip":
                    body = gzip.decompress(body)
                self.assertEqual(json.loads(body)["hours"], 12)
            with urllib.request.urlopen(f"{base}/api/health") as response:
                self.assertEqual(json.loads(response.read()), {"mongo": "ok"})
            with self.assertRaises(urllib.error.HTTPError) as missing:
                urllib.request.urlopen(f"{base}/.env")
            self.assertEqual(missing.exception.code, 404)
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
