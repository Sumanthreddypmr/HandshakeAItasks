#!/usr/bin/env python3
"""
Reference solution: Multi-Source Transaction Reconciliation ETL Pipeline.

Reads POS, ecommerce, and wholesale transaction data from multiple formats,
normalizes product IDs, converts currencies to USD, deduplicates cross-source
transactions, computes daily category aggregates, and flags anomalous transactions.
"""
import csv
import json
import os
import sys
import xml.etree.ElementTree as ET
from collections import defaultdict
from datetime import datetime
import math

DATA_DIR = os.environ.get("DATA_DIR", "/app/data")
OUTPUT_DIR = os.environ.get("OUTPUT_DIR", "/app/output")


def load_exchange_rates(path):
    """Load daily exchange rates as {date_str: {currency: rate_to_usd}}."""
    rates = {}
    with open(path) as f:
        reader = csv.DictReader(f)
        for row in reader:
            rates[row["date"]] = {
                "USD": 1.0,
                "EUR": float(row["EUR_to_USD"]),
                "GBP": float(row["GBP_to_USD"]),
                "JPY": float(row["JPY_to_USD"]),
            }
    return rates


def load_product_mapping(path):
    """Load product mapping: returns dicts mapping each source SKU to canonical_id and category."""
    pos_map = {}
    ecom_map = {}
    wholesale_map = {}
    categories = {}
    with open(path) as f:
        reader = csv.DictReader(f)
        for row in reader:
            cid = row["canonical_id"]
            pos_map[row["pos_sku"]] = cid
            ecom_map[row["ecommerce_sku"]] = cid
            wholesale_map[row["wholesale_code"]] = cid
            categories[cid] = row["category"]
    return pos_map, ecom_map, wholesale_map, categories


def parse_pos_transactions(path, pos_map, rates):
    """Parse POS CSV into normalized transaction records."""
    transactions = []
    with open(path) as f:
        reader = csv.DictReader(f)
        for row in reader:
            dt = datetime.strptime(row["date"], "%m/%d/%Y")
            date_str = dt.strftime("%Y-%m-%d")
            canonical_id = pos_map.get(row["product_sku"], "UNKNOWN")
            qty = int(row["quantity"])
            unit_price = float(row["unit_price"])
            currency = row["currency"]
            
            # Convert to USD
            rate = rates.get(date_str, {}).get(currency, 1.0)
            amount_usd = round(qty * unit_price * rate, 2)
            
            ref_num = ""
            if row["ref_code"]:
                # Extract numeric part from REF-XXXX
                ref_num = row["ref_code"].split("-")[1] if "-" in row["ref_code"] else ""
            
            transactions.append({
                "source": "pos",
                "source_id": row["txn_id"],
                "date": date_str,
                "canonical_product_id": canonical_id,
                "quantity": qty,
                "unit_price_original": unit_price,
                "currency": currency,
                "amount_usd": amount_usd,
                "reference_number": ref_num,
            })
    return transactions


def parse_ecommerce_orders(path, ecom_map, rates):
    """Parse ecommerce JSONL into normalized transaction records."""
    transactions = []
    with open(path) as f:
        for line in f:
            order = json.loads(line.strip())
            # Parse ISO timestamp to date
            ts = order["timestamp"]
            dt = datetime.strptime(ts[:10], "%Y-%m-%d")
            date_str = dt.strftime("%Y-%m-%d")
            currency = order["currency"]
            
            ref_num = ""
            if order.get("reference"):
                # Extract numeric part from ORD-XXXX
                ref_num = order["reference"].split("-")[1] if "-" in order["reference"] else ""
            
            for item in order["items"]:
                canonical_id = ecom_map.get(item["sku"], "UNKNOWN")
                qty = int(item["qty"])
                unit_price = float(item["price"])
                
                rate = rates.get(date_str, {}).get(currency, 1.0)
                amount_usd = round(qty * unit_price * rate, 2)
                
                transactions.append({
                    "source": "ecommerce",
                    "source_id": order["order_id"],
                    "date": date_str,
                    "canonical_product_id": canonical_id,
                    "quantity": qty,
                    "unit_price_original": unit_price,
                    "currency": currency,
                    "amount_usd": amount_usd,
                    "reference_number": ref_num,
                })
    return transactions


def parse_wholesale_invoices(path, wholesale_map, rates):
    """Parse wholesale XML into normalized transaction records."""
    transactions = []
    tree = ET.parse(path)
    root = tree.getroot()
    
    for invoice in root.findall("invoice"):
        inv_num = invoice.find("invoice_number").text
        date_str = invoice.find("invoice_date").text
        currency = invoice.find("currency").text
        
        for item in invoice.find("line_items").findall("item"):
            product_code = item.find("product_code").text
            qty = int(item.find("quantity").text)
            unit_cost = float(item.find("unit_cost").text)
            
            canonical_id = wholesale_map.get(product_code, "UNKNOWN")
            rate = rates.get(date_str, {}).get(currency, 1.0)
            amount_usd = round(qty * unit_cost * rate, 2)
            
            transactions.append({
                "source": "wholesale",
                "source_id": inv_num,
                "date": date_str,
                "canonical_product_id": canonical_id,
                "quantity": qty,
                "unit_price_original": unit_cost,
                "currency": currency,
                "amount_usd": amount_usd,
                "reference_number": "",
            })
    return transactions


def deduplicate_transactions(all_transactions):
    """
    Remove duplicates: a POS transaction with ref REF-XXXX and an ecommerce order
    with ref ORD-XXXX (same numeric suffix) on the same date for the same product
    are considered the same transaction. Keep the POS record, mark ecom as duplicate.
    """
    # Index POS transactions by (reference_number, date, product)
    pos_refs = {}
    for t in all_transactions:
        if t["source"] == "pos" and t["reference_number"]:
            key = (t["reference_number"], t["date"], t["canonical_product_id"])
            pos_refs[key] = t
    
    deduplicated = []
    removed_count = 0
    for t in all_transactions:
        if t["source"] == "ecommerce" and t["reference_number"]:
            key = (t["reference_number"], t["date"], t["canonical_product_id"])
            if key in pos_refs:
                removed_count += 1
                continue  # Skip duplicate
        deduplicated.append(t)
    
    return deduplicated, removed_count


def compute_daily_aggregates(transactions, categories):
    """Compute daily aggregates per product category."""
    # Group by (date, category)
    groups = defaultdict(list)
    for t in transactions:
        cat = categories.get(t["canonical_product_id"], "unknown")
        groups[(t["date"], cat)].append(t)
    
    aggregates = []
    for (date, category), txns in sorted(groups.items()):
        total_revenue = round(sum(t["amount_usd"] for t in txns), 2)
        count = len(txns)
        avg_value = round(total_revenue / count, 2) if count > 0 else 0.0
        
        aggregates.append({
            "date": date,
            "category": category,
            "total_revenue_usd": total_revenue,
            "transaction_count": count,
            "average_transaction_value_usd": avg_value,
        })
    
    return aggregates


def detect_anomalies(transactions, categories):
    """
    Flag transactions where amount_usd > mean + 2*stddev for the product category.
    """
    # Compute per-category statistics
    cat_amounts = defaultdict(list)
    for t in transactions:
        cat = categories.get(t["canonical_product_id"], "unknown")
        cat_amounts[cat].append(t["amount_usd"])
    
    cat_stats = {}
    for cat, amounts in cat_amounts.items():
        n = len(amounts)
        mean = sum(amounts) / n
        variance = sum((x - mean) ** 2 for x in amounts) / n
        stddev = math.sqrt(variance)
        cat_stats[cat] = {"mean": mean, "stddev": stddev, "threshold": mean + 2 * stddev}
    
    anomalies = []
    for t in transactions:
        cat = categories.get(t["canonical_product_id"], "unknown")
        stats = cat_stats[cat]
        if t["amount_usd"] > stats["threshold"]:
            anomalies.append({
                "source": t["source"],
                "source_id": t["source_id"],
                "date": t["date"],
                "canonical_product_id": t["canonical_product_id"],
                "category": cat,
                "amount_usd": t["amount_usd"],
                "category_mean_usd": round(stats["mean"], 2),
                "category_stddev_usd": round(stats["stddev"], 2),
                "threshold_usd": round(stats["threshold"], 2),
            })
    
    return sorted(anomalies, key=lambda x: x["amount_usd"], reverse=True)


def main():
    # Load reference data
    rates = load_exchange_rates(f"{DATA_DIR}/exchange_rates.csv")
    pos_map, ecom_map, wholesale_map, categories = load_product_mapping(f"{DATA_DIR}/product_mapping.csv")
    
    # Parse all sources
    pos_txns = parse_pos_transactions(f"{DATA_DIR}/pos_transactions.csv", pos_map, rates)
    ecom_txns = parse_ecommerce_orders(f"{DATA_DIR}/ecommerce_orders.jsonl", ecom_map, rates)
    wholesale_txns = parse_wholesale_invoices(f"{DATA_DIR}/wholesale_invoices.xml", wholesale_map, rates)
    
    all_transactions = pos_txns + ecom_txns + wholesale_txns
    
    # Deduplicate
    deduplicated, dup_count = deduplicate_transactions(all_transactions)
    
    # Compute daily aggregates
    aggregates = compute_daily_aggregates(deduplicated, categories)
    
    # Detect anomalies
    anomalies = detect_anomalies(deduplicated, categories)
    
    # Write outputs
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    
    reconciled = {
        "metadata": {
            "generated_at": datetime.now().strftime("%Y-%m-%dT%H:%M:%SZ"),
            "total_transactions": len(deduplicated),
            "duplicates_removed": dup_count,
            "sources": {
                "pos": len(pos_txns),
                "ecommerce": len(ecom_txns),
                "wholesale": len(wholesale_txns),
            }
        },
        "daily_aggregates": aggregates,
    }
    
    anomaly_report = {
        "metadata": {
            "total_anomalies": len(anomalies),
            "detection_method": "category_zscore_2sigma",
        },
        "anomalies": anomalies,
    }
    
    with open(f"{OUTPUT_DIR}/reconciled_ledger.json", "w") as f:
        json.dump(reconciled, f, indent=2)
    
    with open(f"{OUTPUT_DIR}/anomaly_report.json", "w") as f:
        json.dump(anomaly_report, f, indent=2)
    
    print(f"Pipeline complete:")
    print(f"  Total transactions parsed: {len(all_transactions)}")
    print(f"  Duplicates removed: {dup_count}")
    print(f"  Final transactions: {len(deduplicated)}")
    print(f"  Daily aggregate records: {len(aggregates)}")
    print(f"  Anomalies detected: {len(anomalies)}")


if __name__ == "__main__":
    main()
