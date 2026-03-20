# orders.explore.lkml
# Primary explore for revenue, product, and customer analytics.
# All revenue and basket KPIs are defined once in kpi_measures view
# and referenced here — preventing metric drift across dashboards.

connection: "bigquery_ecomm_prod"

include: "/looker/*.view.lkml"

explore: orders {
  label: "Orders & Revenue"
  description: "Order-level analytics: revenue, basket size, refunds, product performance"

  join: dim_customer {
    type: left_outer
    sql_on: ${orders.customer_id} = ${dim_customer.customer_id}
            AND ${dim_customer.is_active} ;;
    relationship: many_to_one
  }

  join: dim_product {
    type: left_outer
    sql_on: ${orders.product_id} = ${dim_product.product_id} ;;
    relationship: many_to_one
  }

  join: dim_date {
    type: left_outer
    sql_on: ${orders.order_date_sk} = ${dim_date.date_sk} ;;
    relationship: many_to_one
  }

  join: dim_channel {
    type: left_outer
    sql_on: ${orders.channel_id} = ${dim_channel.channel_id} ;;
    relationship: many_to_one
  }

  # Plug in pre-aggregated KPI materialised view as a derived table join
  join: kpi_measures {
    type: left_outer
    sql_on: ${orders.order_date} = ${kpi_measures.order_date}
            AND ${orders.channel_name} = ${kpi_measures.channel_name}
            AND ${orders.product_category} = ${kpi_measures.product_category} ;;
    relationship: many_to_one
  }

  # ── Always-on filters (prevent full-scan queries) ──────────────────────
  always_filter: {
    filters: [
      orders.order_date: "30 days"
    ]
  }

  # ── Access control by channel (row-level security) ─────────────────────
  access_filter: {
    field: dim_channel.channel_id
    user_attribute: allowed_channel_ids
  }
}

explore: conversion_funnel {
  label: "Conversion Funnel"
  description: "Session to order conversion analytics: sessions, add-to-cart, checkout, conversion rate"
  from: fact_sessions

  join: dim_channel {
    type: left_outer
    sql_on: ${conversion_funnel.channel_id} = ${dim_channel.channel_id} ;;
    relationship: many_to_one
  }

  join: dim_date {
    type: left_outer
    sql_on: ${conversion_funnel.session_date_sk} = ${dim_date.date_sk} ;;
    relationship: many_to_one
  }

  always_filter: {
    filters: [
      conversion_funnel.session_date: "30 days"
    ]
  }
}
