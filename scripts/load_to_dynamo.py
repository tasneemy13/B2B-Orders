#!/usr/bin/env python3
"""Load ORDER items into the `orders` DynamoDB table straight from the
gzipped dataset files, without ever decompressing to disk.

Each order is enriched with the retailer/area risk signals the decision
engine expects (retailer_reliability_score, retailer_is_serial_canceller,
area_base_refusal_rate, area_traffic_congestion_index, device_retailer_count,
is_new_retailer, retailer_total_orders_placed, retailer_completion_rate) by
joining against retailers.jsonl.gz and delivery_areas.jsonl.gz in memory.
device_retailer_count is the number of distinct retailer_ids sharing this
order's device_id -- the ghost-account ring size -- computed once from
retailers.jsonl before any orders are read. retailer_total_orders_placed/
retailer_completion_rate let the decision engine tell an established, clean
retailer apart from a per-order risk flag.
The hidden ground-truth fields (order_completed, failure_type) are
deliberately left out of the DynamoDB item -- the decision engine should
never see them, and scripts/measure_accuracy.py re-joins them from the
dataset file instead.

--limit takes a seeded reservoir sample (Algorithm R) over the order
stream, not just the first N rows, so it isn't biased toward whatever
period sorts first in orders.jsonl.

Writes go through DynamoDB's batch_write_item (25 items per request, with
retry of any UnprocessedItems).
"""
import argparse
import gzip
import json
import random
import time
from collections import defaultdict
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
    """Also computes device_retailer_count: how many distinct retailer_ids
    share each device_id (the ghost-account ring size), joined onto each
    retailer by its own device_id."""
    retailers = []
    with _open_gz("retailers.jsonl.gz") as f:
        for line in f:
            retailers.append(json.loads(line))

    device_retailer_ids = defaultdict(set)
    for retailer in retailers:
        device_retailer_ids[retailer["device_id"]].add(retailer["retailer_id"])

    index = {}
    for retailer in retailers:
        index[retailer["retailer_id"]] = {
            "reliability_score": retailer["reliability_score"],
            "is_serial_canceller": retailer["is_serial_canceller"],
            "device_retailer_count": len(device_retailer_ids[retailer["device_id"]]),
            "total_orders_placed": retailer["total_orders_placed"],
            "completion_rate": retailer["completion_rate"] if retailer["completion_rate"] is not None else 1.0,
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
        "device_retailer_count": retailer.get("device_retailer_count", 1),
        "is_new_retailer": order.get("is_new_retailer", False),
        "retailer_total_orders_placed": retailer.get("total_orders_placed", 0),
        "retailer_completion_rate": retailer.get("completion_rate", 1.0),
    }
    return _to_dynamo_number(item)


def _iter_orders(limit, seed):
    if limit is None:
        with _open_gz("orders.jsonl.gz") as f:
            for line in f:
                yield json.loads(line)
        return

    # Reservoir sampling (Algorithm R): a uniform random sample of `limit`
    # orders in one streaming pass, seeded for reproducibility.
    rng = random.Random(seed)
    reservoir = []
    with _open_gz("orders.jsonl.gz") as f:
        for i, line in enumerate(f):
            if i < limit:
                reservoir.append(line)
            else:
                j = rng.randint(0, i)
                if j < limit:
                    reservoir[j] = line
    for line in reservoir:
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
        help="Load a seeded random sample of N orders instead of all of them.",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Seed for the --limit reservoir sample (default: 42).",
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

    for order in _iter_orders(args.limit, args.seed):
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
