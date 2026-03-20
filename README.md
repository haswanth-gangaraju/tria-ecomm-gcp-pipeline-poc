# Tria Ecommerce GCP Analytics Pipeline POC

> End-to-end GCP data platform for ecommerce reporting: Pub/Sub → Dataflow → BigQuery → Looker semantic layer + Gemini enrichment

## Overview

This POC demonstrates the full data engineering lifecycle for an ecommerce analytics platform on GCP — from real-time event ingestion through BigQuery dimensional modelling to a Looker semantic layer with standardised KPI definitions and Gemini-powered product catalogue enrichment.

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         Ecommerce Event Sources                          │
│  Order Service  │  Payment Service  │  Product Catalogue  │  Fulfilment  │
└────────┬────────┴────────┬──────────┴──────────┬──────────┴──────┬───────┘
         │                 │                      │                 │
         ▼                 ▼                      ▼                 ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                    Cloud Pub/Sub (Event Topics)                          │
│  orders_topic  │  payments_topic  │  products_topic  │  fulfilment_topic  │
└─────────────────────────────┬───────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                    Google Cloud Dataflow                                  │
│   Streaming pipeline: deduplicate → validate → type-cast → route         │
└─────────────────────────────┬───────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                  BigQuery (ecomm_dw dataset)                              │
│                                                                          │
│  Bronze Layer          Silver Layer              Gold Layer (Star Schema) │
│  raw_events/      →   stg_orders/           →   fact_orders              │
│  raw_products/        stg_products/              fact_order_lines         │
│  raw_customers/       stg_customers/             dim_customer             │
│                        stg_fulfilment/            dim_product             │
│                                                   dim_date                │
│                                                                          │
│  KPI Materialised Views:                                                  │
│  mv_daily_revenue │ mv_basket_size │ mv_conversion_funnel                 │
└─────────────────────────────┬───────────────────────────────────────────┘
                              │
         ┌────────────────────┴──────────────────┐
         ▼                                       ▼
┌─────────────────────┐              ┌─────────────────────────────────┐
│  Looker Semantic    │              │  Google Gemini API               │
│  Layer (LookML)     │              │  Product enrichment:            │
│  - orders explore   │              │  - Category auto-tagging        │
│  - products explore │              │  - Review sentiment scoring     │
│  - revenue measures │              │  - Semantic search embeddings   │
│  - 12 KPI metrics   │              │  Output → BigQuery              │
└─────────────────────┘              └─────────────────────────────────┘
```

## Key Components

| Component | Technology | Purpose |
|-----------|-----------|---------|
| Event ingestion | Cloud Pub/Sub + Dataflow | Real-time order/product/customer events |
| Bronze layer | BigQuery (raw tables) | Immutable event landing zone |
| Silver layer | BigQuery (staging views) | Cleansed, type-cast, deduplicated |
| Gold layer | BigQuery (star schema) | Fact + dimension tables for analytics |
| KPI layer | BigQuery materialised views | Pre-aggregated, cost-optimised analytics |
| Semantic layer | Looker / LookML | Self-serve BI, standardised metric definitions |
| AI enrichment | Google Gemini API | Product tagging, review sentiment, embeddings |

## BigQuery Schema — Star Schema

### Fact: orders
```sql
CREATE TABLE ecomm_dw.fact_orders
PARTITION BY DATE(order_date)
CLUSTER BY customer_id, product_category
AS SELECT ...
```

### KPIs — Materialised Views
| Metric | Definition | Grain |
|--------|-----------|-------|
| `kpi_gross_revenue` | SUM(unit_price * quantity) | Daily × Product × Channel |
| `kpi_net_revenue` | gross_revenue - refunds - discounts | Daily × Product × Channel |
| `kpi_avg_basket_size` | gross_revenue / COUNT(DISTINCT order_id) | Daily × Channel |
| `kpi_conversion_rate` | orders / sessions | Daily × Channel |
| `kpi_refund_rate` | refund_amount / gross_revenue | Daily × Product |
| `kpi_units_per_order` | SUM(quantity) / COUNT(DISTINCT order_id) | Daily × Product |

## Looker Semantic Layer

### KPI Explore Structure
```lookml
explore: orders {
  label: "Orders & Revenue"
  join: dim_customer {
    type: left_outer
    sql_on: ${orders.customer_id} = ${dim_customer.customer_id} ;;
    relationship: many_to_one
  }
  join: dim_product {
    type: left_outer
    sql_on: ${orders.product_id} = ${dim_product.product_id} ;;
    relationship: many_to_one
  }
}
```

## Gemini Integration

```python
# gemini/enrich_products.py
import google.generativeai as genai

def enrich_product_catalogue(product_name: str, description: str) -> dict:
    """Auto-tag product categories and generate semantic embeddings via Gemini."""
    model = genai.GenerativeModel("gemini-pro")
    prompt = f"""
    Product: {product_name}
    Description: {description}

    Return JSON with:
    - category_tags: list of 3-5 relevant tags
    - sentiment_keywords: key positive attributes
    - search_embedding_hint: 10-word searchable summary
    """
    response = model.generate_content(prompt)
    return response.text
```

## Quick Start

```bash
# Install dependencies
pip install -r requirements.txt

# Generate sample ecommerce events
python pipelines/generate_events.py --orders 500 --days 30

# Validate BigQuery schema assertions
python bigquery_ddl/assert_schema.py

# Run Gemini enrichment on sample products
python gemini/enrich_products.py --input sample_data/products.json
```

## Project Structure

```
tria-ecomm-gcp-pipeline-poc/
├── bigquery_ddl/               ← BigQuery table DDL and materialised view SQL
│   ├── 01_star_schema.sql      ← fact_orders, dim_*, partitioning, clustering
│   ├── 02_materialised_views.sql ← KPI materialised views
│   └── assert_schema.py        ← Schema integrity assertions
├── looker/                     ← LookML semantic layer definitions
│   ├── orders.explore.lkml     ← Orders explore with joins
│   ├── kpi_measures.view.lkml  ← Standardised KPI measure definitions
│   └── dim_product.view.lkml   ← Product dimension view
├── pipelines/                  ← Dataflow pipeline code + sample data generator
│   ├── dataflow_pipeline.py    ← Apache Beam streaming pipeline
│   └── generate_events.py      ← Sample ecommerce event generator
├── gemini/                     ← Gemini API integration scripts
│   └── enrich_products.py      ← Product catalogue enrichment
├── requirements.txt
└── README.md
```

## Skills Demonstrated

- **GCP / BigQuery**: Star schema design, partitioning, clustering, materialised views, BI Engine
- **Looker / LookML**: Explores, derived tables, standardised KPI measures, self-serve BI
- **Dataflow / Pub/Sub**: Real-time streaming ingestion, deduplication, late-arriving data
- **Google Gemini**: AI-enhanced data enrichment, product tagging, semantic embeddings
- **Ecommerce Domain**: Order, product, customer, funnel analytics, refund rate, basket size
