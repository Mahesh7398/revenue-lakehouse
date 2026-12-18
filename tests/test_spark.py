import importlib.util, unittest, tempfile, json, sqlite3
from pathlib import Path
from lakehouse.generate import generate
from lakehouse.contract import reference

@unittest.skipUnless(importlib.util.find_spec("pyspark"),"PySpark not installed")
class SparkTests(unittest.TestCase):
    def test_stream_incremental(self):
        from lakehouse.pipeline import run, session
        spark=session()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                source=Path(tmp)/"source"; source.mkdir()
                root=Path(tmp)/"warehouse"
                a,b=generate(20)
                for i,events in enumerate((a,b,[])):
                    if events:
                        (source/f"{i}.json").write_text("".join(json.dumps(e)+"\n" for e in events))
                    metrics=run(spark,source,root)
                    expected=reference(a if i==0 else a+b)
                    self.assertEqual(metrics["active_orders"],len(expected[0]))
                    self.assertEqual(metrics["rejected_events"],expected[2])
                    with sqlite3.connect(root/"serving.sqlite") as db:
                        rows=db.execute("SELECT * FROM revenue").fetchall()
                    self.assertEqual({tuple(r[:3]):list(r[3:]) for r in rows},expected[1])
                    self.assertEqual(metrics["bronze_events"],len(a) if i==0 else len(a+b))
        finally:
            spark.stop()
