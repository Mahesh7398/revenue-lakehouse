"""Synthetic order change data; never uses employer or customer data."""
import argparse, json, random
from pathlib import Path

def generate(n=1000, seed=42):
    if n < 4:
        raise ValueError("At least four orders required")
    rng = random.Random(seed)
    first = []
    for i in range(n):
        first.append(dict(event_id=f"E{i:07d}-1", order_id=f"O{i:07d}", version=1,
            op="UPSERT", order_date=f"2025-{rng.randint(1,12):02d}-{rng.randint(1,28):02d}",
            customer_id=f"C{rng.randint(1,100):03d}", region=rng.choice(["APAC","EMEA","NA"]),
            product=rng.choice(["Analytics","CRM","Support"]), amount_cents=rng.randint(1000,250000)))
    second = [dict(first[0], event_id="correction-0", version=2, amount_cents=5000),
              dict(first[1], event_id="deletion-1", version=2, op="DELETE"),
              dict(first[2], event_id="correction-2", version=3, amount_cents=8000),
              dict(first[2], event_id="late-2", version=2, amount_cents=100),
              dict(first[0]), dict(first[3], event_id="invalid-3", amount_cents=-50)]
    return first, second

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--output", type=Path, default=Path("data/incoming"))
    p.add_argument("--orders", type=int, default=1000)
    p.add_argument("--batch", choices=["first","second","all"], default="all")
    a = p.parse_args()
    a.output.mkdir(parents=True, exist_ok=True)
    batches = generate(a.orders)
    for i in ([0,1] if a.batch == "all" else [0] if a.batch == "first" else [1]):
        dest = a.output / f"batch-{i+1:02d}.json"
        if dest.exists():
            raise SystemExit(f"Refusing to rewrite immutable source: {dest}")
        tmp = dest.with_suffix(".tmp")
        tmp.write_text("".join(json.dumps(e)+"\n" for e in batches[i]))
        tmp.rename(dest)
        print(f"{dest}: {len(batches[i])} events")
if __name__ == "__main__":
    main()
