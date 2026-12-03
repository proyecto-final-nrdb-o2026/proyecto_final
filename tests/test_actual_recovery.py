import contextlib
import io
import os
import tempfile
import types
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from etl import actual


class MemoryCollection:
    def __init__(self):
        self.documents = {}

    def bulk_write(self, operations, ordered=False):
        inserted = {}
        for index, operation in enumerate(operations):
            key = operation._filter["_id"]
            if key not in self.documents:
                self.documents[key] = operation._doc["$setOnInsert"]
                inserted[index] = key
        return types.SimpleNamespace(upserted_ids=inserted)


class RecoveryTest(unittest.TestCase):
    def test_restart_recovers_new_row_without_duplicate(self):
        header = ["latitude", "longitude", "acq_date", "acq_time", "satellite"]
        old = dict(zip(header, ["1", "2", "2026-12-02", "1200", "N20"]))
        new = dict(zip(header, ["3", "4", "2026-12-02", "1201", "N20"]))
        product = "VIIRS_NOAA20_NRT"
        collection = MemoryCollection()
        client = types.SimpleNamespace(close=lambda: None)
        first_ingested_at = None

        with tempfile.TemporaryDirectory() as directory:
            for index, rows in enumerate(([old], [old, new], [old, new])):
                clock = types.SimpleNamespace(monotonic=lambda: 1, sleep=lambda _: (_ for _ in ()).throw(KeyboardInterrupt()))
                with patch.object(actual, "OUTPUT_ROOT", Path(directory)), \
                     patch.object(actual, "PRODUCTS", {product: "NOAA-20", "VIIRS_NOAA21_NRT": "NOAA-21"}), \
                     patch.object(actual, "fetch_product", side_effect=lambda client, key, requested, area: (header, rows if requested == product else [])), \
                     patch.object(actual, "connect_mongo", return_value=(client, collection, "localhost", 27017, "firms", "events")), \
                     patch.object(actual, "session_timestamp", return_value=str(index)), \
                     patch.object(actual, "time", clock), \
                     patch.dict(os.environ, {"MAP_KEY": "fake"}), \
                     patch("sys.argv", ["actual.py"]), \
                     contextlib.redirect_stdout(io.StringIO()):
                    self.assertEqual(actual.main(), 0)
                old_document = collection.documents[actual.fingerprint(product, old)]
                self.assertIsInstance(old_document.get("ingested_at"), datetime)
                self.assertEqual(old_document["ingested_at"].utcoffset(), timezone.utc.utcoffset(None))
                if first_ingested_at is None:
                    first_ingested_at = old_document["ingested_at"]
                else:
                    self.assertEqual(old_document["ingested_at"], first_ingested_at)

        self.assertEqual(set(collection.documents), {actual.fingerprint(product, old), actual.fingerprint(product, new)})
        self.assertIsInstance(collection.documents[actual.fingerprint(product, new)].get("ingested_at"), datetime)


if __name__ == "__main__":
    unittest.main()
