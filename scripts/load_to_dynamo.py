#!/usr/bin/env python3
"""Load ORDER items into the `orders` DynamoDB table straight from the
gzipped dataset files, without ever decompressing to disk.

Each order is enriched with the retailer/area risk signals the decision
engine expects (retailer_reliability_score, retailer_is_serial_canceller,
area_base_refusal_rate, area_traffic_congestion_index) by joining against
retailers.jsonl.gz and delivery_areas.jsonl.gz in memory. The hidden
ground-truth fields (order_completed, failure_type) are deliberately left
out of the DynamoDB item -- the decision engine should never see them, and
scripts/measure_accuracy.py re-joins them from the dataset file instead.

Writes go through DynamoDB's batch_write_item (25 items per request, with
retry of any UnprocessedItems).
"""
import argparse
import gzip
import json
import time
from decimal import Decimal
from pathlib import Path

import boto3
from boto3.dynamodb.types import TypeSerializer

DATA_DIR = Path(__file__).resolve().parent.parent / "data"
TABLE_NAME = "orders"
BATCH_SIZE = 25


def _open_gz(name):
    return gzip.open(DATA_DIR / name, "rt")


def _to_dynamo_number(value):
    """Recursively convert floats to Decimal so boto3 can serialize them."""
    if isinstance(value, float):
        return Decimal(str(value))
    if isinstance(value, dict):
        return {k: _to_dynamo_number(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_to_dynamo_number(v) for v in value]
    return value


def _load_retailer_index():
    index = {}
    with _open_gz("retailers.jsonl.gz") as f:
        for line in f:
            retailer = json.loads(line)
            index[retailer["retailer_id"]] = {
                "reliability_score": retailer["reliability_score"],
                "is_serial_canceller": retailer["is_serial_canceller"],
            }
    return index


def _load_area_index():
    index = {}
    with _open_gz("delivery_areas.jsonl.gz") as f:
        for line in f:
            area = json.loads(line)
            index[area["area_id"]] = {
                "base_refusal_rate": area["base_refusal_rate"],
                "traffic_congestion_index": area["traffic_congestion_index"],
            }
    return index


def _build_order_item(order, retailer_index, area_index):
    retailer = retailer_index.get(order["retailer_id"], {})
    area = area_index.get(order["area_id"], {})

    item = {
        "PK": f"ORDER#{order['order_id']}",
        "SK": "ORDER",
        "order_id": order["order_id"],
        "retailer_id": order["retailer_id"],
        "area_id": order["area_id"],
        "retailer_home_area_id": order["retailer_home_area_id"],
        "order_datetime": order["order_datetime"],
        "payment_method": order["payment_method"],
        "order_value_egp": order["order_value_egp"],
        "gap_days_since_prior_order": order["gap_days_since_prior_order"],
        "value_zscore_vs_retailer_history": order["value_zscore_vs_retailer_history"],
        "retailer_reliability_score": retailer.get("reliability_score", 0.5),
        "retailer_is_serial_canceller": retailer.get("is_serial_canceller", False),
        "area_base_refusal_rate": area.get("base_refusal_rate", 0.05),
        "area_traffic_congestion_index": area.get("traffic_congestion_index", 0.0),
    }
    return _to_dynamo_number(item)


def _iter_orders(limit):
    with _open_gz("orders.jsonl.gz") as f:
        for i, line in enumerate(f):
            if limit is not None and i >= limit:
                break
            yield json.loads(line)


def _batch_write(client, items):
    """Write items via batch_write_item, retrying UnprocessedItems with
    backoff."""
    request_items = {
        TABLE_NAME: [{"PutRequest": {"Item": item}} for item in items]
    }
    backoff = 0.5
    while request_items:
        response = client.batch_write_item(RequestItems=request_items)
        request_items = response.get("UnprocessedItems", {})
        if request_items:
            time.sleep(backoff)
            backoff = min(backoff * 2, 10)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Only load the first N orders (in file order).",
    )
    parser.add_argument("--region", default="eu-north-1")
    args = parser.parse_args()

    session = boto3.session.Session(region_name=args.region)
    client = session.client("dynamodb")

    serializer = TypeSerializer()

    print("Loading retailer/area lookup tables...")
    retailer_index = _load_retailer_index()
    area_index = _load_area_index()
    print(f"  {len(retailer_index)} retailers, {len(area_index)} areas")

    loaded = 0
    batch = []
    start = time.time()

    for order in _iter_orders(args.limit):
        item = _build_order_item(order, retailer_index, area_index)
        batch.append({k: serializer.serialize(v) for k, v in item.items()})

        if len(batch) == BATCH_SIZE:
            _batch_write(client, batch)
            loaded += len(batch)
            batch = []
            if loaded % 1000 == 0:
                elapsed = time.time() - start
                print(f"  loaded {loaded} orders ({loaded / elapsed:.0f}/s)")

    if batch:
        _batch_write(client, batch)
        loaded += len(batch)

    elapsed = time.time() - start
    print(f"Done: loaded {loaded} orders into '{TABLE_NAME}' in {elapsed:.1f}s")


if __name__ == "__main__":
    main()
