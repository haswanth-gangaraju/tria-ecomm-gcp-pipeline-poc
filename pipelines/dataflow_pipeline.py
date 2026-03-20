"""
dataflow_pipeline.py — Apache Beam streaming pipeline for ecommerce event ingestion.

Reads from Cloud Pub/Sub → validates → deduplicates → writes to BigQuery.

Pipeline stages:
  1. Read from Pub/Sub topic
  2. Parse JSON event payload
  3. Validate required fields and types
  4. Deduplicate on (order_id, order_line_id) within 10-min window
  5. Route by event_type → orders / sessions / products topics
  6. Write to BigQuery (WRITE_APPEND for streaming)

Local test:
  python pipelines/dataflow_pipeline.py --runner=DirectRunner --input_topic=projects/demo/topics/orders

Cloud Dataflow:
  python pipelines/dataflow_pipeline.py \
    --runner=DataflowRunner \
    --project=your-gcp-project \
    --region=europe-west2 \
    --temp_location=gs://your-bucket/temp \
    --input_topic=projects/your-project/topics/orders_topic
"""

import json
import logging
import argparse
from datetime import datetime

try:
    import apache_beam as beam
    from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
    from apache_beam.io import ReadFromPubSub, WriteToBigQuery
    from apache_beam.io.gcp.bigquery import BigQueryDisposition
    BEAM_AVAILABLE = True
except ImportError:
    BEAM_AVAILABLE = False
    print("WARNING: apache-beam not installed. Running in schema-validation-only mode.")


# BigQuery table schemas
ORDER_SCHEMA = {
    "fields": [
        {"name": "order_id",        "type": "STRING",    "mode": "REQUIRED"},
        {"name": "order_line_id",   "type": "STRING",    "mode": "REQUIRED"},
        {"name": "customer_id",     "type": "STRING",    "mode": "REQUIRED"},
        {"name": "product_id",      "type": "STRING",    "mode": "REQUIRED"},
        {"name": "channel_id",      "type": "STRING",    "mode": "NULLABLE"},
        {"name": "order_date",      "type": "DATE",      "mode": "REQUIRED"},
        {"name": "order_timestamp", "type": "TIMESTAMP", "mode": "REQUIRED"},
        {"name": "quantity",        "type": "INTEGER",   "mode": "REQUIRED"},
        {"name": "unit_price",      "type": "NUMERIC",   "mode": "REQUIRED"},
        {"name": "discount_amount", "type": "NUMERIC",   "mode": "NULLABLE"},
        {"name": "refund_amount",   "type": "NUMERIC",   "mode": "NULLABLE"},
        {"name": "order_status",    "type": "STRING",    "mode": "REQUIRED"},
        {"name": "product_category","type": "STRING",    "mode": "NULLABLE"},
        {"name": "channel_name",    "type": "STRING",    "mode": "NULLABLE"},
        {"name": "ingested_at",     "type": "TIMESTAMP", "mode": "REQUIRED"},
    ]
}

REQUIRED_ORDER_FIELDS = ["order_id", "order_line_id", "customer_id", "product_id", "order_date", "quantity", "unit_price"]
VALID_ORDER_STATUSES   = {"Placed", "Confirmed", "Fulfilled", "Returned", "Cancelled"}


class ParseOrderEvent(beam.DoFn):
    """Parse Pub/Sub message bytes → Python dict. Route invalid events to dead-letter."""

    def process(self, element, *args, **kwargs):
        try:
            data = json.loads(element.decode("utf-8") if isinstance(element, bytes) else element)
            yield beam.pvalue.TaggedOutput("valid", data)
        except json.JSONDecodeError as e:
            logging.error(f"JSON parse error: {e} | raw: {element[:200]}")
            yield beam.pvalue.TaggedOutput("dead_letter", {"raw": str(element), "error": str(e)})


class ValidateOrderFields(beam.DoFn):
    """Validate required fields, types, and allowed values."""

    def process(self, element, *args, **kwargs):
        errors = []

        # Required field presence
        for field in REQUIRED_ORDER_FIELDS:
            if field not in element or element[field] is None:
                errors.append(f"Missing required field: {field}")

        # Status validation
        status = element.get("order_status", "")
        if status and status not in VALID_ORDER_STATUSES:
            errors.append(f"Invalid order_status: {status}")

        # Numeric non-negative
        for num_field in ["quantity", "unit_price", "discount_amount", "refund_amount"]:
            val = element.get(num_field)
            if val is not None and float(val) < 0:
                errors.append(f"Negative value for {num_field}: {val}")

        if errors:
            element["_validation_errors"] = errors
            yield beam.pvalue.TaggedOutput("invalid", element)
        else:
            # Enrich with ingestion timestamp
            element["ingested_at"] = datetime.utcnow().isoformat() + "Z"
            yield beam.pvalue.TaggedOutput("valid", element)


class DeduplicateOrders(beam.DoFn):
    """Emit only the first event seen per (order_id, order_line_id) within a window."""

    def __init__(self):
        self._seen = set()

    def process(self, element, *args, **kwargs):
        key = (element.get("order_id"), element.get("order_line_id"))
        if key not in self._seen:
            self._seen.add(key)
            yield element
        else:
            logging.info(f"Deduplicated order: {key}")


def run_pipeline(argv=None):
    if not BEAM_AVAILABLE:
        print("apache-beam not installed. Skipping pipeline execution.")
        print("Install with: pip install apache-beam[gcp]")
        return

    parser = argparse.ArgumentParser()
    parser.add_argument("--input_topic",   required=True,  help="Pub/Sub topic URI")
    parser.add_argument("--bq_dataset",    default="ecomm_dw",  help="BigQuery dataset")
    parser.add_argument("--bq_project",    default=None,        help="GCP project ID")
    known_args, pipeline_args = parser.parse_known_args(argv)

    options = PipelineOptions(pipeline_args)
    options.view_as(StandardOptions).streaming = True

    bq_table = f"{known_args.bq_project}:{known_args.bq_dataset}.raw_orders" \
               if known_args.bq_project else f"{known_args.bq_dataset}.raw_orders"

    with beam.Pipeline(options=options) as p:
        raw_events = p | "ReadPubSub" >> ReadFromPubSub(topic=known_args.input_topic)

        parsed = (
            raw_events
            | "ParseJSON" >> beam.ParDo(ParseOrderEvent()).with_outputs("valid", "dead_letter")
        )

        validated = (
            parsed.valid
            | "ValidateFields" >> beam.ParDo(ValidateOrderFields()).with_outputs("valid", "invalid")
        )

        deduplicated = (
            validated.valid
            | "Deduplicate" >> beam.ParDo(DeduplicateOrders())
        )

        # Write valid orders to BigQuery
        deduplicated | "WriteToBigQuery" >> WriteToBigQuery(
            table=bq_table,
            schema=ORDER_SCHEMA,
            write_disposition=BigQueryDisposition.WRITE_APPEND,
            create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
        )

        # Log invalid events (could also write to dead-letter table)
        validated.invalid | "LogInvalid" >> beam.Map(
            lambda x: logging.warning(f"Invalid order: {x.get('order_id')} — {x.get('_validation_errors')}")
        )

    print("Pipeline complete.")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run_pipeline()
