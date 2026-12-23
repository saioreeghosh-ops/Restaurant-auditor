import pandas as pd
from pipeline import run


def test_reconciliation_and_outputs():
    metrics = run()
    rec = pd.read_csv("data/reconciliation.csv").iloc[0]
    matched = pd.read_csv("data/matched_orders.csv")
    queue = pd.read_csv("data/review_queue.csv")

    assert metrics["raw_rows"] == 5
    assert round(rec["paid_gross_usd"] + rec["refunded_usd"], 2) == rec["raw_gross_usd"]
    assert len(matched) == 5
    assert matched["match_score"].between(0, 100).all()
    assert len(queue) == metrics["review_queue_count"]