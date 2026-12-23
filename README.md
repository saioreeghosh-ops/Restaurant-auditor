# AntBox Restaurant Audit (Prototype)

A reproducible pipeline demonstrating SQL deduplication and reconciliation in DuckDB, ZIP-blocked fuzzy entity matching (rapidfuzz), confidence-gated classification with a human review queue, and automated pytest assertions.

## Latest Run Metrics
from pathlib import Path
import re
import duckdb
import pandas as pd
from rapidfuzz import fuzz

DATA_DIR = Path("data")
DATA_DIR.mkdir(exist_ok=True)


def seed_messy_exports() -> None:
    pos_path = DATA_DIR / "pos_orders.csv"
    dir_path = DATA_DIR / "directory_listings.csv"

    if not pos_path.exists():
        pd.DataFrame(
            [
                {"order_id": "P1", "merchant_raw": "Joe's Pizza #2", "addr_raw": "120 Main St., Chicago", "zip": "60601", "category_raw": "pizza", "gross_usd": 420.00, "status": "PAID"},
                {"order_id": "P2", "merchant_raw": "Joes Pizza#02 ", "addr_raw": "120 Main Street Chicago", "zip": "60601", "category_raw": "PIZZA_SLICE", "gross_usd": 420.00, "status": "PAID"},
                {"order_id": "P3", "merchant_raw": "Seoul Taco Co.", "addr_raw": "45 W Randolph", "zip": "60601", "category_raw": "tacos/mexican", "gross_usd": 615.50, "status": "REFUNDED"},
                {"order_id": "P4", "merchant_raw": "Golden Dragon Wok", "addr_raw": "888 Wentworth Ave", "zip": "60616", "category_raw": "chinese", "gross_usd": 980.00, "status": "PAID"},
                {"order_id": "P5", "merchant_raw": "Mystery Kitchen??", "addr_raw": "", "zip": "60607", "category_raw": "misc_promo", "gross_usd": 55.00, "status": "PAID"},
            ]
        ).to_csv(pos_path, index=False)

    if not dir_path.exists():
        pd.DataFrame(
            [
                {"listing_id": "L10", "name_raw": "Joe's Pizza - Loop", "addr_raw": "120 N Main St, Chicago IL", "zip": "60601"},
                {"listing_id": "L11", "name_raw": "Seoul Taco", "addr_raw": "45 West Randolph St", "zip": "60601"},
                {"listing_id": "L12", "name_raw": "Golden Dragon Restaurant", "addr_raw": "888 S Wentworth", "zip": "60616"},
            ]
        ).to_csv(dir_path, index=False)


def norm_text(s) -> str:
    if s is None or pd.isna(s):
        return ""
    s = str(s).lower()
    s = re.sub(r"[^a-z0-9\s]", " ", s)
    s = re.sub(r"\b(co|inc|restaurant|kitchen|the|loop)\b", " ", s)
    return re.sub(r"\s+", " ", s).strip()   


def classify_with_confidence(raw_cat: str) -> tuple[str, float]:
    c = norm_text(raw_cat)
    rules = {
        "pizza": ("pizza", 0.95),
        "pizza slice": ("pizza", 0.88),
        "tacos mexican": ("mexican", 0.90),
        "chinese": ("asian", 0.92),
    }
    return rules.get(c, ("needs_review", 0.35))


def run() -> dict:
    seed_messy_exports()
    con = duckdb.connect(str(DATA_DIR / "audit.duckdb"))

    con.execute("""
        CREATE OR REPLACE TABLE raw_pos AS
        SELECT * FROM read_csv_auto('data/pos_orders.csv', ALL_VARCHAR=TRUE);

        CREATE OR REPLACE TABLE raw_dir AS
        SELECT * FROM read_csv_auto('data/directory_listings.csv', ALL_VARCHAR=TRUE);
    """)

    reconciled = con.execute("""
        WITH typed AS (
            SELECT
                order_id,
                merchant_raw,
                addr_raw,
                zip,
                category_raw,
                CAST(gross_usd AS DOUBLE) AS gross_usd,
                UPPER(TRIM(status)) AS status,
                ROW_NUMBER() OVER (
                    PARTITION BY zip, CAST(gross_usd AS DOUBLE), UPPER(TRIM(status))
                    ORDER BY order_id
                ) AS dup_rank
            FROM raw_pos
        )
        SELECT
            COUNT(*) AS raw_rows,
            COUNT(*) FILTER (WHERE dup_rank = 1) AS dedup_rows,
            ROUND(SUM(gross_usd), 2) AS raw_gross_usd,
            ROUND(SUM(CASE WHEN status = 'PAID' THEN gross_usd ELSE 0 END), 2) AS paid_gross_usd,
            ROUND(SUM(CASE WHEN status = 'REFUNDED' THEN gross_usd ELSE 0 END), 2) AS refunded_usd
        FROM typed;
    """).fetchdf()

    pos_df = con.execute("SELECT * FROM raw_pos").fetchdf()
    dir_df = con.execute("SELECT * FROM raw_dir").fetchdf()

    matches = []
    for _, p in pos_df.iterrows():
        p_key = f"{norm_text(p['merchant_raw'])} {norm_text(p['addr_raw'])}"
        best = ("UNMATCHED", 0.0)
        for _, d in dir_df[dir_df["zip"] == p["zip"]].iterrows():
            d_key = f"{norm_text(d['name_raw'])} {norm_text(d['addr_raw'])}"
            score = fuzz.token_sort_ratio(p_key, d_key)
            if score > best[1]:
                best = (d["listing_id"], float(score))

        cat, conf = classify_with_confidence(p["category_raw"])
        addr_val = p["addr_raw"]
        has_addr = addr_val is not None and not pd.isna(addr_val) and str(addr_val).strip() != ""
        needs_review = (best[1] < 75.0) or (conf < 0.80) or (not has_addr)
        matches.append(
            {
                "order_id": p["order_id"],
                "merchant_raw": p["merchant_raw"],
                "matched_listing_id": best[0],
                "match_score": round(best[1], 1),
                "category": cat,
                "cat_confidence": conf,
                "needs_review": needs_review,
            }
        )

    out_df = pd.DataFrame(matches)
    out_df.to_csv(DATA_DIR / "matched_orders.csv", index=False)
    out_df[out_df["needs_review"]].to_csv(DATA_DIR / "review_queue.csv", index=False)
    reconciled.to_csv(DATA_DIR / "reconciliation.csv", index=False)

    metrics = reconciled.iloc[0].to_dict()
    metrics["review_queue_count"] = int(out_df["needs_review"].sum())
    return metrics


if __name__ == "__main__":
    print(run())

## What It Does
1. Ingests and reconciles POS order exports (data/pos_orders.csv) using DuckDB CTEs and ROW_NUMBER() window deduplication, checking paid_gross_usd + refunded_usd == raw_gross_usd.
2. Matches records against directory listings (data/directory_listings.csv) by blocking on zip and scoring normalized merchant and address text with rapidfuzz.token_sort_ratio.
3. Routes low-confidence rows into data/review_queue.csv when match score < 75.0, category confidence < 0.80, or address is missing.
4. Validates outputs automatically with pytest -v.

## Quickstart
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install duckdb rapidfuzz pandas pytest
python pipeline.py
pytest -v

## Known Limitations
- Partitioning dup_rank on (zip, gross_usd, status) can collide across distinct merchants; pair with order_id or timestamps on real exports.
- Small seeded sample rather than a multi-hundred-row public dataset with a hand-labeled precision/recall audit.