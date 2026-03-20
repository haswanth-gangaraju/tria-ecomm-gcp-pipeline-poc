-- ============================================================
-- 01_star_schema.sql
-- BigQuery — Ecommerce DWH Star Schema
-- Dataset: ecomm_dw
-- ============================================================

-- Dimension: Customer
CREATE OR REPLACE TABLE `ecomm_dw.dim_customer` (
    customer_sk     INT64   NOT NULL,
    customer_id     STRING  NOT NULL,
    email_domain    STRING,
    customer_tier   STRING,   -- 'Bronze' | 'Silver' | 'Gold' | 'Platinum'
    acquisition_channel STRING, -- 'Organic' | 'Paid' | 'Email' | 'Referral' | 'Social'
    country         STRING,
    signup_date     DATE,
    is_active       BOOL    NOT NULL DEFAULT TRUE,
    valid_from      DATE    NOT NULL,
    valid_to        DATE    NOT NULL DEFAULT '9999-12-31'
)
OPTIONS (
    description = 'Customer dimension with SCD Type 2 tracking on tier and channel'
);

-- Dimension: Product
CREATE OR REPLACE TABLE `ecomm_dw.dim_product` (
    product_sk      INT64   NOT NULL,
    product_id      STRING  NOT NULL,
    product_name    STRING  NOT NULL,
    product_category STRING NOT NULL,   -- Gemini-enriched
    sub_category    STRING,             -- Gemini-enriched
    brand           STRING,
    sku             STRING,
    unit_cost       NUMERIC,
    is_available    BOOL    NOT NULL DEFAULT TRUE,
    category_tags   ARRAY<STRING>,      -- Gemini-generated tags
    sentiment_score FLOAT64,            -- Gemini-scored from reviews
    gemini_enriched_at TIMESTAMP
)
OPTIONS (
    description = 'Product dimension enriched with Gemini AI category tags and sentiment scores'
);

-- Dimension: Date
CREATE OR REPLACE TABLE `ecomm_dw.dim_date` (
    date_sk         INT64   NOT NULL,
    calendar_date   DATE    NOT NULL,
    calendar_year   INT64   NOT NULL,
    calendar_month  INT64   NOT NULL,
    calendar_day    INT64   NOT NULL,
    day_name        STRING  NOT NULL,
    is_weekend      BOOL    NOT NULL,
    week_of_year    INT64   NOT NULL,
    is_month_end    BOOL    NOT NULL DEFAULT FALSE,
    fiscal_year     INT64   NOT NULL,
    fiscal_quarter  INT64   NOT NULL
)
OPTIONS (
    description = 'Pre-populated date dimension covering 2020-2030'
);

-- Dimension: Channel
CREATE OR REPLACE TABLE `ecomm_dw.dim_channel` (
    channel_sk      INT64   NOT NULL,
    channel_id      STRING  NOT NULL,
    channel_name    STRING  NOT NULL,   -- 'Web' | 'Mobile App' | 'Marketplace' | 'Social'
    channel_type    STRING  NOT NULL,
    is_owned        BOOL    NOT NULL DEFAULT TRUE
)
OPTIONS (
    description = 'Sales channel dimension'
);

-- Fact: Orders (order-level grain, partitioned by date, clustered for fast analytics)
CREATE OR REPLACE TABLE `ecomm_dw.fact_orders`
PARTITION BY order_date
CLUSTER BY customer_id, product_category
OPTIONS (
    description = 'Order fact table at order-line grain, partitioned by order_date, clustered by customer and product category',
    partition_expiration_days = NULL,
    require_partition_filter = FALSE
) AS
SELECT
    CAST(FORMAT_DATE('%Y%m%d', o.order_date) AS INT64) AS order_date_sk,
    o.order_id,
    o.order_line_id,
    o.customer_id,
    o.product_id,
    o.channel_id,
    o.order_date,
    o.order_timestamp,
    o.quantity,
    o.unit_price,
    o.discount_amount,
    o.refund_amount,
    o.quantity * o.unit_price                               AS gross_line_value,
    o.quantity * o.unit_price - o.discount_amount           AS net_line_value,
    o.quantity * o.unit_price - o.discount_amount - o.refund_amount AS settled_value,
    o.order_status,  -- 'Placed' | 'Confirmed' | 'Fulfilled' | 'Returned' | 'Cancelled'
    o.fulfilment_date,
    o.product_category,
    o.channel_name,
    CURRENT_TIMESTAMP() AS loaded_at
FROM `ecomm_dw.stg_orders` o
WHERE o.order_date IS NOT NULL;

-- Fact: Sessions (funnel analytics — conversion rate denominator)
CREATE OR REPLACE TABLE `ecomm_dw.fact_sessions`
PARTITION BY session_date
CLUSTER BY channel_id, customer_id
OPTIONS (
    description = 'Session fact for conversion funnel analysis'
) AS
SELECT
    s.session_id,
    s.customer_id,
    s.channel_id,
    s.session_date,
    s.session_start,
    s.pages_viewed,
    s.add_to_cart_count,
    s.checkout_initiated,
    s.order_placed,        -- 1 if session resulted in an order
    s.order_id,            -- NULL if no order placed
    CURRENT_TIMESTAMP() AS loaded_at
FROM `ecomm_dw.stg_sessions` s;
