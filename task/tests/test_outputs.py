"""
Verifier for the multi-source transaction reconciliation ETL pipeline.
Validates structure, counts, deduplication, aggregation, and anomaly detection.
"""
import json
import math
import os

LEDGER_PATH = "/app/output/reconciled_ledger.json"
ANOMALY_PATH = "/app/output/anomaly_report.json"


def load_json(path):
    with open(path) as f:
        return json.load(f)


def test_ledger_file_exists():
    """Reconciled ledger output file must exist."""
    assert os.path.isfile(LEDGER_PATH), f"{LEDGER_PATH} not found"


def test_anomaly_file_exists():
    """Anomaly report output file must exist."""
    assert os.path.isfile(ANOMALY_PATH), f"{ANOMALY_PATH} not found"


def test_ledger_metadata_structure():
    """Ledger metadata must contain required fields with correct types."""
    data = load_json(LEDGER_PATH)
    assert "metadata" in data
    meta = data["metadata"]
    assert isinstance(meta["total_transactions"], int)
    assert isinstance(meta["duplicates_removed"], int)
    assert isinstance(meta["sources"], dict)
    assert set(meta["sources"].keys()) == {"pos", "ecommerce", "wholesale"}
    for v in meta["sources"].values():
        assert isinstance(v, int)


def test_ledger_transaction_counts():
    """Verify total transactions and source counts after parsing."""
    data = load_json(LEDGER_PATH)
    meta = data["metadata"]
    assert meta["sources"]["pos"] == 80
    assert meta["sources"]["ecommerce"] == 60
    assert meta["sources"]["wholesale"] == 40
    assert meta["total_transactions"] == 160


def test_ledger_deduplication():
    """Verify correct number of duplicates removed via cross-reference matching."""
    data = load_json(LEDGER_PATH)
    assert data["metadata"]["duplicates_removed"] == 20


def test_ledger_aggregates_structure():
    """Each daily aggregate record must have the required schema."""
    data = load_json(LEDGER_PATH)
    assert "daily_aggregates" in data
    aggs = data["daily_aggregates"]
    assert len(aggs) > 0
    for agg in aggs:
        assert "date" in agg
        assert "category" in agg
        assert "total_revenue_usd" in agg
        assert "transaction_count" in agg
        assert "average_transaction_value_usd" in agg
        assert isinstance(agg["transaction_count"], int)
        assert isinstance(agg["total_revenue_usd"], (int, float))
        assert isinstance(agg["average_transaction_value_usd"], (int, float))


def test_ledger_aggregates_count():
    """Verify total number of daily aggregate records."""
    data = load_json(LEDGER_PATH)
    assert len(data["daily_aggregates"]) == 50


def test_ledger_aggregates_sorting():
    """Daily aggregates must be sorted by (date, category) ascending."""
    data = load_json(LEDGER_PATH)
    aggs = data["daily_aggregates"]
    keys = [(a["date"], a["category"]) for a in aggs]
    assert keys == sorted(keys), "daily_aggregates not sorted by (date, category)"


def test_ledger_total_revenue():
    """Total revenue across all aggregates should match expected value within tolerance."""
    data = load_json(LEDGER_PATH)
    total = sum(a["total_revenue_usd"] for a in data["daily_aggregates"])
    assert math.isclose(total, 167009.19, rel_tol=0.005), f"Total revenue {total} not within 0.5% of expected"


def test_ledger_transaction_count_consistency():
    """Sum of transaction_count across aggregates must equal total_transactions."""
    data = load_json(LEDGER_PATH)
    total_from_aggs = sum(a["transaction_count"] for a in data["daily_aggregates"])
    assert total_from_aggs == data["metadata"]["total_transactions"]


def test_ledger_categories():
    """All four expected product categories must appear in aggregates."""
    data = load_json(LEDGER_PATH)
    cats = set(a["category"] for a in data["daily_aggregates"])
    assert cats == {"electronics", "furniture", "office_supplies", "peripherals"}


def test_ledger_average_calculation():
    """Average transaction value must equal total_revenue / transaction_count for each aggregate."""
    data = load_json(LEDGER_PATH)
    for agg in data["daily_aggregates"]:
        expected_avg = round(agg["total_revenue_usd"] / agg["transaction_count"], 2)
        assert math.isclose(agg["average_transaction_value_usd"], expected_avg, abs_tol=0.02), \
            f"Avg mismatch for {agg['date']}/{agg['category']}: got {agg['average_transaction_value_usd']}, expected {expected_avg}"


def test_anomaly_metadata_structure():
    """Anomaly report metadata must have required fields."""
    data = load_json(ANOMALY_PATH)
    assert "metadata" in data
    meta = data["metadata"]
    assert isinstance(meta["total_anomalies"], int)
    assert meta["detection_method"] == "category_zscore_2sigma"


def test_anomaly_count():
    """Verify correct number of anomalies detected."""
    data = load_json(ANOMALY_PATH)
    assert data["metadata"]["total_anomalies"] == 13
    assert len(data["anomalies"]) == 13


def test_anomaly_record_structure():
    """Each anomaly record must contain all required fields."""
    data = load_json(ANOMALY_PATH)
    required_fields = {"source", "source_id", "date", "canonical_product_id",
                       "category", "amount_usd", "category_mean_usd",
                       "category_stddev_usd", "threshold_usd"}
    for anom in data["anomalies"]:
        assert required_fields.issubset(set(anom.keys())), f"Missing fields in anomaly record"
        assert anom["source"] in ("pos", "ecommerce", "wholesale")


def test_anomaly_sorting():
    """Anomalies must be sorted by amount_usd descending."""
    data = load_json(ANOMALY_PATH)
    amounts = [a["amount_usd"] for a in data["anomalies"]]
    assert amounts == sorted(amounts, reverse=True), "Anomalies not sorted by amount_usd descending"


def test_anomaly_threshold_logic():
    """Each anomaly's amount_usd must exceed its stated threshold (mean + 2*stddev)."""
    data = load_json(ANOMALY_PATH)
    for anom in data["anomalies"]:
        threshold = anom["category_mean_usd"] + 2 * anom["category_stddev_usd"]
        assert math.isclose(anom["threshold_usd"], threshold, abs_tol=0.05), \
            f"Threshold mismatch: stated {anom['threshold_usd']}, computed {threshold}"
        assert anom["amount_usd"] > anom["threshold_usd"], \
            f"Anomaly amount {anom['amount_usd']} not above threshold {anom['threshold_usd']}"


def test_anomaly_categories_distribution():
    """Anomalies should span all four categories."""
    data = load_json(ANOMALY_PATH)
    cats = set(a["category"] for a in data["anomalies"])
    assert cats == {"electronics", "furniture", "office_supplies", "peripherals"}

