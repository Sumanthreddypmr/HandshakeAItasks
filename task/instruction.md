Build an ETL pipeline that reconciles transaction data from three sources into a unified daily revenue report with anomaly detection.

Input data lives in `/app/data/`:

- `pos_transactions.csv` — Point-of-sale records. Columns: `txn_id`, `date` (MM/DD/YYYY), `product_sku`, `quantity`, `unit_price`, `currency`, `store_id`, `ref_code`. The `ref_code` field (when present) has the format `REF-NNNN` where NNNN is a numeric cross-reference.
- `ecommerce_orders.jsonl` — One JSON object per line. Fields: `order_id`, `timestamp` (ISO 8601), `items` (array of `{sku, qty, price}`), `currency`, `customer_id`, `reference`. The `reference` field (when present) has the format `ORD-NNNN`.
- `wholesale_invoices.xml` — Root element `<invoices>`, each `<invoice>` contains `invoice_number`, `invoice_date` (YYYY-MM-DD), `currency`, `buyer_id`, and `<line_items>` with `<item>` children having `product_code`, `quantity`, `unit_cost`.
- `product_mapping.csv` — Maps source-specific SKUs to a canonical product ID and category. Columns: `canonical_id`, `pos_sku`, `ecommerce_sku`, `wholesale_code`, `category`, `product_name`.
- `exchange_rates.csv` — Daily conversion rates. Columns: `date`, `EUR_to_USD`, `GBP_to_USD`, `JPY_to_USD`.

Pipeline requirements:

1. **Parse** all three transaction sources.
2. **Normalize** product identifiers to `canonical_id` using the mapping table.
3. **Convert** all monetary amounts to USD. For each transaction compute: `amount_usd = quantity * unit_price * exchange_rate` where the exchange rate is looked up by the transaction's date and currency (USD rate is 1.0). Round to 2 decimal places.
4. **Deduplicate** cross-source entries: a POS record and an ecommerce record refer to the same transaction when their numeric reference suffixes match (e.g. `REF-1001` and `ORD-1001`), they share the same date, and the same canonical product ID. Keep the POS record and discard the ecommerce duplicate.
5. **Aggregate** daily revenue by product category: for each unique (date, category) pair, compute `total_revenue_usd`, `transaction_count`, and `average_transaction_value_usd` (= total / count, rounded to 2 decimals).
6. **Detect anomalies**: flag any transaction whose `amount_usd` exceeds the category mean plus 2 population standard deviations (computed across all deduplicated transactions in that category). Sort flagged transactions by `amount_usd` descending.

Write two output files:

`/app/output/reconciled_ledger.json`:
```json
{
  "metadata": {
    "total_transactions": <int>,
    "duplicates_removed": <int>,
    "sources": {"pos": <int>, "ecommerce": <int>, "wholesale": <int>}
  },
  "daily_aggregates": [
    {
      "date": "YYYY-MM-DD",
      "category": "<string>",
      "total_revenue_usd": <float>,
      "transaction_count": <int>,
      "average_transaction_value_usd": <float>
    }
  ]
}
```

`/app/output/anomaly_report.json`:
```json
{
  "metadata": {
    "total_anomalies": <int>,
    "detection_method": "category_zscore_2sigma"
  },
  "anomalies": [
    {
      "source": "<pos|ecommerce|wholesale>",
      "source_id": "<string>",
      "date": "YYYY-MM-DD",
      "canonical_product_id": "<string>",
      "category": "<string>",
      "amount_usd": <float>,
      "category_mean_usd": <float>,
      "category_stddev_usd": <float>,
      "threshold_usd": <float>
    }
  ]
}
```

The `daily_aggregates` array must be sorted by (date, category) ascending. The `metadata.sources` counts reflect pre-deduplication parsing totals per source. Round all `*_usd` fields to 2 decimal places.
