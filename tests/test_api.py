import sqlite3, tempfile, unittest
from pathlib import Path
from fastapi.testclient import TestClient
from lakehouse.api import create_app

class ApiTests(unittest.TestCase):
    def test_filters_and_invalid_input(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/"test.sqlite"
            with sqlite3.connect(path) as db:
                db.execute("CREATE TABLE revenue(month,region,product,revenue_cents,order_count)")
                db.executemany("INSERT INTO revenue VALUES(?,?,?,?,?)",[
                    ("2025-01","NA","CRM",1000,1),("2025-01","APAC","CRM",2000,2)])
                db.execute("CREATE TABLE run_metrics(payload)")
                db.execute("INSERT INTO run_metrics VALUES ('{}')")
            client=TestClient(create_app(path))
            self.assertEqual(client.get("/health").status_code,200)
            self.assertEqual(client.get("/revenue?region=NA").json()["total_revenue_cents"],1000)
            self.assertEqual(client.get("/revenue").json()["total_orders"],3)
            self.assertEqual(client.get("/revenue",params={"region":"NA' OR 1=1"}).status_code,422)
            self.assertEqual(client.get("/revenue?month=2025-99").status_code,422)
    def test_unavailable(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(TestClient(create_app(Path(tmp)/"absent.sqlite")).get("/health").status_code,503)
