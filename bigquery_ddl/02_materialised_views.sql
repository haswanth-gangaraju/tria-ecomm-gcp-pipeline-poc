-- ============================================================
-- 02_materialised_views.sql
-- BigQuery Materialised Views — Pre-aggregated KPI layer
-- Refreshed automatically by BigQuery; used by Looker PDTs
-- ============================================================

-- KPI: Daily Revenue by Channel and Category
CREATE MATERIALIZED VIEW `ecomm_dw.mv_daily_revenue`
PARTITION BY order_date
CLUSTER BY channel_name, product_category
OPTIONS (
    enable_refresh = true,
    refresh_interval_minutes = 60,
    description = 'Pre-aggregated daily revenue KPIs by channel and product category'
)
AS
SELECT
    o.order_date,
    o.channel_name,
    o.product_category,
    COUNT(DISTINCT o.order_id)                          AS kpi_order_count,
    SUM(o.quantity)                                     AS kpi_total_units,
    SUM(o.gross_line_value)                             AS kpi_gross_revenue,
    SUM(o.discount_amount)                              AS kpi_total_discounts,
    SUM(o.refund_amount)                                AS kpi_total_refunds,
    SUM(o.settled_value)                                AS kpi_net_revenue,
    SAFE_DIVIDE(SUM(o.refund_amount), SUM(o.gross_line_value))
                                                        AS kpi_refund_rate,
    SAFE_DIVIDE(SUM(o.gross_line_value), COUNT(DISTINCT o.order_id))
                                                        AS kpi_avg_basket_value,
    SAFE_DIVIDE(SUM(o.quantity), COUNT(DISTINCT o.order_id))
                                                        AS kpi_units_per_order
FROM `ecomm_dw.fact_orders` o
GROUP BY 1, 2, 3;

-- KPI: Conversion Funnel by Channel (daily)
CREATE MATERIALIZED VIEW `ecomm_dw.mv_conversion_funnel`
PARTITION BY session_date
CLUSTER BY channel_id
OPTIONS (
    enable_refresh = true,
    refresh_interval_minutes = 60,
    description = 'Daily conversion funnel metrics: sessions -> add-to-cart -> checkout -> order'
)
AS
SELECT
    s.session_date,
    s.channel_id,
    d.channel_name,
    COUNT(DISTINCT s.session_id)                            AS kpi_total_sessions,
    SUM(s.add_to_cart_count)                                AS kpi_add_to_cart_events,
    COUNTIF(s.checkout_initiated = TRUE)                    AS kpi_checkout_sessions,
    COUNTIF(s.order_placed = 1)                             AS kpi_converted_sessions,
    SAFE_DIVIDE(COUNTIF(s.order_placed = 1), COUNT(DISTINCT s.session_id))
                                                            AS kpi_conversion_rate,
    SAFE_DIVIDE(COUNTIF(s.checkout_initiated = TRUE), COUNT(DISTINCT s.session_id))
                                                            AS kpi_checkout_rate,
    SAFE_DIVIDE(
        COUNTIF(s.order_placed = 1),
        NULLIF(COUNTIF(s.checkout_initiated = TRUE), 0)
    )                                                       AS kpi_checkout_to_order_rate
FROM `ecomm_dw.fact_sessions` s
JOIN `ecomm_dw.dim_channel` d ON s.channel_id = d.channel_id
GROUP BY 1, 2, 3;

-- KPI: Customer cohort revenue (monthly, for LTV analysis)
CREATE MATERIALIZED VIEW `ecomm_dw.mv_customer_cohort_revenue`
OPTIONS (
    enable_refresh = true,
    refresh_interval_minutes = 720,
    description = 'Monthly customer cohort revenue for LTV and retention analysis'
)
AS
SELECT
    DATE_TRUNC(c.signup_date, MONTH)                        AS cohort_month,
    DATE_TRUNC(o.order_date, MONTH)                         AS order_month,
    DATE_DIFF(DATE_TRUNC(o.order_date, MONTH), DATE_TRUNC(c.signup_date, MONTH), MONTH)
                                                            AS months_since_signup,
    COUNT(DISTINCT o.customer_id)                           AS kpi_active_customers,
    COUNT(DISTINCT o.order_id)                              AS kpi_orders,
    SUM(o.settled_value)                                    AS kpi_cohort_revenue,
    SAFE_DIVIDE(SUM(o.settled_value), COUNT(DISTINCT o.customer_id))
                                                            AS kpi_revenue_per_customer
FROM `ecomm_dw.fact_orders` o
JOIN `ecomm_dw.dim_customer` c ON o.customer_id = c.customer_id AND c.is_active = TRUE
GROUP BY 1, 2, 3;
