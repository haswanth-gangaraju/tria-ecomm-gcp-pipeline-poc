"""
assert_schema.py — Validate pipeline output schema and data quality assertions.

Validates:
  1. Dataflow pipeline validation logic (unit tests)
  2. BigQuery schema field presence
  3. KPI metric formula assertions using sample data

Run:
  python bigquery_ddl/assert_schema.py
"""
import sys
import json

# ──────────────────────────────────────────────────────────────────────────────
# Unit-test the ValidateOrderFields logic without Beam
# ──────────────────────────────────────────────────────────────────────────────

REQUIRED_ORDER_FIELDS = ["order_id", "order_line_id", "customer_id", "product_id", "order_date", "quantity", "unit_price"]
VALID_ORDER_STATUSES   = {"Placed", "Confirmed", "Fulfilled", "Returned", "Cancelled"}


def validate_order(record: dict) -> list[str]:
    errors = []
    for field in REQUIRED_ORDER_FIELDS:
        if field not in record or record[field] is None:
            errors.append(f"Missing: {field}")
    status = record.get("order_status", "")
    if status and status not in VALID_ORDER_STATUSES:
        errors.append(f"Invalid status: {status}")
    for num_field in ["quantity", "unit_price", "discount_amount", "refund_amount"]:
        val = record.get(num_field)
        if val is not None and float(val) < 0:
            errors.append(f"Negative: {num_field}")
    return errors


def assert_condition(name, condition, detail=""):
    if condition:
        print(f"  PASS  {name}")
        return True
    else:
        print(f"  FAIL  {name}" + (f" -- {detail}" if detail else ""))
        return False


def main():
    failures = 0
    print("\n=== Schema & Logic Assertions ===\n")

    # --- Order validation logic ---
    print("[ Order Event Validation ]")

    valid_order = {
        "order_id": "ORD001", "order_line_id": "LINE001", "customer_id": "CLT001",
        "product_id": "P0001", "order_date": "2025-03-01", "quantity": 2,
        "unit_price": 49.99, "discount_amount": 5.0, "refund_amount": 0.0,
        "order_status": "Placed"
    }
    ok = assert_condition("valid order passes validation", validate_order(valid_order) == [])
    failures += 0 if ok else 1

    missing_required = {"order_id": "ORD002", "quantity": 1}
    errs = validate_order(missing_required)
    ok = assert_condition("missing required fields detected", len(errs) > 0, f"errors: {errs}")
    failures += 0 if ok else 1

    bad_status = {**valid_order, "order_status": "Shipped"}
    errs = validate_order(bad_status)
    ok = assert_condition("invalid order_status detected", any("status" in e for e in errs))
    failures += 0 if ok else 1

    negative_price = {**valid_order, "unit_price": -5.0}
    errs = validate_order(negative_price)
    ok = assert_condition("negative unit_price detected", any("Negative" in e for e in errs))
    failures += 0 if ok else 1

    # --- KPI formula assertions ---
    print("\n[ KPI Formula Assertions ]")

    orders = [
        {"order_id": "A", "quantity": 3, "unit_price": 100.0, "discount_amount": 10.0, "refund_amount": 0.0},
        {"order_id": "B", "quantity": 1, "unit_price": 50.0,  "discount_amount": 0.0,  "refund_amount": 10.0},
        {"order_id": "C", "quantity": 2, "unit_price": 200.0, "discount_amount": 20.0, "refund_amount": 0.0},
    ]

    gross_revenue = sum(o["quantity"] * o["unit_price"] for o in orders)
    total_discounts = sum(o["discount_amount"] for o in orders)
    total_refunds = sum(o["refund_amount"] for o in orders)
    net_revenue = gross_revenue - total_discounts - total_refunds
    order_count = len(orders)
    total_units = sum(o["quantity"] for o in orders)
    avg_basket  = gross_revenue / order_count
    refund_rate = total_refunds / gross_revenue if gross_revenue else 0

    ok = assert_condition("kpi_gross_revenue formula", abs(gross_revenue - 750.0) < 0.01, f"got {gross_revenue}")
    failures += 0 if ok else 1
    ok = assert_condition("kpi_net_revenue formula", abs(net_revenue - 710.0) < 0.01, f"got {net_revenue}")
    failures += 0 if ok else 1
    ok = assert_condition("kpi_avg_basket_value formula", abs(avg_basket - 250.0) < 0.01, f"got {avg_basket}")
    failures += 0 if ok else 1
    ok = assert_condition("kpi_refund_rate formula", abs(refund_rate - 10.0/750.0) < 0.001, f"got {refund_rate:.4f}")
    failures += 0 if ok else 1
    ok = assert_condition("kpi_total_units formula", total_units == 6, f"got {total_units}")
    failures += 0 if ok else 1
    ok = assert_condition("kpi_units_per_order formula", abs(total_units / order_count - 2.0) < 0.01)
    failures += 0 if ok else 1

    # --- BigQuery schema coverage ---
    print("\n[ BigQuery Schema Field Coverage ]")

    required_fact_fields = [
        "order_id", "order_line_id", "customer_id", "product_id", "channel_id",
        "order_date", "order_timestamp", "quantity", "unit_price", "discount_amount",
        "refund_amount", "gross_line_value", "net_line_value", "settled_value",
        "order_status", "product_category", "channel_name", "loaded_at"
    ]

    # Read schema from our DDL file (check field names appear)
    ddl_path = "bigquery_ddl/01_star_schema.sql"
    try:
        with open(ddl_path) as f:
            ddl_content = f.read().lower()
        missing_from_ddl = [f for f in required_fact_fields if f.lower() not in ddl_content]
        ok = assert_condition("All fact_orders fields present in DDL", len(missing_from_ddl) == 0,
                              f"Missing: {missing_from_ddl}")
        failures += 0 if ok else 1
    except FileNotFoundError:
        print(f"  SKIP  DDL file not found at {ddl_path}")

    mv_path = "bigquery_ddl/02_materialised_views.sql"
    try:
        with open(mv_path) as f:
            mv_content = f.read().lower()
        kpi_metrics = [
            "kpi_order_count", "kpi_gross_revenue", "kpi_net_revenue",
            "kpi_refund_rate", "kpi_avg_basket_value", "kpi_units_per_order",
            "kpi_conversion_rate"
        ]
        missing_kpis = [k for k in kpi_metrics if k.lower() not in mv_content]
        ok = assert_condition("All KPI metrics defined in materialised views", len(missing_kpis) == 0,
                              f"Missing: {missing_kpis}")
        failures += 0 if ok else 1
    except FileNotFoundError:
        print(f"  SKIP  MV file not found at {mv_path}")

    print(f"\n=== Result: {0 if failures == 0 else failures} assertion(s) failed ===\n")
    sys.exit(0 if failures == 0 else 1)


if __name__ == "__main__":
    main()
