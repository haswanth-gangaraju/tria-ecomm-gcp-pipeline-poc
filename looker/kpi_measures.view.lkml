# kpi_measures.view.lkml
# Standardised KPI measure definitions — single source of truth for all revenue,
# conversion, and basket metrics across Looker explores.
# All dashboards consume these measures; no ad-hoc metric definitions allowed.

view: kpi_measures {
  derived_table: {
    sql: SELECT * FROM `ecomm_dw.mv_daily_revenue` ;;
  }

  # ── Dimensions ──────────────────────────────────────────────────────────

  dimension: order_date {
    type: date
    sql: ${TABLE}.order_date ;;
    label: "Order Date"
  }

  dimension: channel_name {
    type: string
    sql: ${TABLE}.channel_name ;;
    label: "Sales Channel"
  }

  dimension: product_category {
    type: string
    sql: ${TABLE}.product_category ;;
    label: "Product Category"
  }

  # ── Revenue Measures ────────────────────────────────────────────────────

  measure: kpi_gross_revenue {
    type: sum
    sql: ${TABLE}.kpi_gross_revenue ;;
    label: "Gross Revenue (GBP)"
    description: "Total order value before discounts and refunds"
    value_format_name: "gbp"
    tags: ["revenue", "kpi"]
  }

  measure: kpi_net_revenue {
    type: sum
    sql: ${TABLE}.kpi_net_revenue ;;
    label: "Net Revenue (GBP)"
    description: "Gross revenue minus discounts and refunds"
    value_format_name: "gbp"
    tags: ["revenue", "kpi"]
  }

  measure: kpi_total_discounts {
    type: sum
    sql: ${TABLE}.kpi_total_discounts ;;
    label: "Total Discounts (GBP)"
    value_format_name: "gbp"
    tags: ["revenue"]
  }

  measure: kpi_total_refunds {
    type: sum
    sql: ${TABLE}.kpi_total_refunds ;;
    label: "Total Refunds (GBP)"
    value_format_name: "gbp"
    tags: ["revenue"]
  }

  measure: kpi_refund_rate {
    type: average
    sql: ${TABLE}.kpi_refund_rate ;;
    label: "Refund Rate (%)"
    description: "Refund amount as a percentage of gross revenue"
    value_format_name: "percent_2"
    tags: ["kpi", "quality"]
  }

  # ── Basket Measures ─────────────────────────────────────────────────────

  measure: kpi_order_count {
    type: sum
    sql: ${TABLE}.kpi_order_count ;;
    label: "Order Count"
    tags: ["volume", "kpi"]
  }

  measure: kpi_total_units {
    type: sum
    sql: ${TABLE}.kpi_total_units ;;
    label: "Units Sold"
    tags: ["volume"]
  }

  measure: kpi_avg_basket_value {
    type: average
    sql: ${TABLE}.kpi_avg_basket_value ;;
    label: "Avg Basket Value (GBP)"
    description: "Average order value = Gross Revenue / Order Count"
    value_format_name: "gbp"
    tags: ["kpi", "basket"]
  }

  measure: kpi_units_per_order {
    type: average
    sql: ${TABLE}.kpi_units_per_order ;;
    label: "Units per Order"
    description: "Average units in each order"
    value_format: "0.0"
    tags: ["basket"]
  }
}
