"""Read-only REST service. Bind to localhost; no authentication in this demo."""
import json, os, sqlite3
from contextlib import closing
from pathlib import Path
from typing import Literal
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel


class RevenueRow(BaseModel):
    month: str
    region: str
    product: str
    revenue_cents: int
    order_count: int


class RevenueResponse(BaseModel):
    rows: list[RevenueRow]
    total_revenue_cents: int
    total_orders: int


class HealthResponse(BaseModel):
    status: str
    metrics: dict[str, int]


def create_app(path=None):
    app=FastAPI(title="Revenue Lakehouse",version="1.0")
    db_path=Path(path or os.getenv("REVENUE_DB","warehouse/serving.sqlite"))
    def connect():
        try:
            db=sqlite3.connect(db_path.resolve().as_uri()+"?mode=ro",uri=True)
            db.row_factory=sqlite3.Row
            return db
        except sqlite3.Error as exc:
            raise HTTPException(503,"Serving snapshot unavailable") from exc

    @app.get("/health", response_model=HealthResponse)
    def health():
        with closing(connect()) as db:
            result=db.execute("SELECT payload FROM run_metrics").fetchone()
        return {"status":"ok","metrics":json.loads(result[0])}

    @app.get("/revenue", response_model=RevenueResponse)
    def revenue(month: str | None=Query(None,pattern=r"^\d{4}-(0[1-9]|1[0-2])$"),
                region: Literal["APAC","EMEA","NA"]|None=None,
                product: Literal["Analytics","CRM","Support"]|None=None):
        filters=[]; values=[]
        for col,val in (("month",month),("region",region),("product",product)):
            if val is not None:
                filters.append(col+" = ?"); values.append(val)
        sql="SELECT month,region,product,revenue_cents,order_count FROM revenue"
        if filters:
            sql+=" WHERE "+" AND ".join(filters)
        sql+=" ORDER BY month,region,product"
        with closing(connect()) as db:
            rows=[dict(r) for r in db.execute(sql,values)]
        return {"rows":rows,"total_revenue_cents":sum(r["revenue_cents"] for r in rows),
                "total_orders":sum(r["order_count"] for r in rows)}
    return app

app=create_app()
