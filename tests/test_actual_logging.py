import os
import subprocess
import sys
import unittest


class ActualLoggingTest(unittest.TestCase):
    def test_http_request_does_not_log_key(self):
        script = '''
import os
import httpx
from etl import actual
os.environ["MAP_KEY"] = "synthetic-secret-for-test"
def fail_connection():
    raise ValueError("synthetic connection failure")
actual.connect_mongo = fail_connection
actual.main()
with httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(200))) as client:
    client.get("https://example.invalid/" + os.environ["MAP_KEY"])
'''
        result = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            env={**os.environ},
            check=True,
        )
        self.assertIn("synthetic connection failure", result.stderr)
        self.assertNotIn("synthetic-secret-for-test", result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main()
