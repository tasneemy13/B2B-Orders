#!/usr/bin/env python3
"""Compare DECISION items in DynamoDB against the hidden ground-truth
fields (order_completed, failure_type) in the dataset.

The decision engine never sees order_completed/failure_type -- they're
withheld from the ORDER item written by load_to_dynamo.py -- so this script
re-joins them from data/orders.jsonl.gz by order_id to score the engine.

A decision counts as "flagged" if its outcome is MANUAL_REVIEW or DECLINE
(i.e. anything that doesn't let the order sail through as AUTO_APPROVE).
Recall/false-positive rate are computed against that flagged/not-flagged
split.
"""
import argparse
import gzip
import json
from collections import Counter
from pathlib import Path

import boto3

DATA_DIR = Path(__file__).resolve().parent.parent / "data"
TABLE_NAME = "orders"
FLAGGED_OUTCOMES = {"MANUAL_REVIEW", "DECLINE"}
FAILURE_TYPES = [
    "REFUSAL",
    "GHOST_ACCOUNT",
    "SERIAL_CANCEL",
    "ADDRESS_ANOMALY",
    "PAYMENT_CASCADE",
    "BULK_ANOMALY",
]


def _load_ground_truth():
    truth = {}
    with gzip.open(DATA_DIR / "orders.jsonl.gz", "rt") as f:
        for line in f:
            order = json.loads(line)
            truth[order["order_id"]] = (
                order["order_completed"],
                order["failure_type"],
            )
    return truth


def _load_decisions(region):
    session = boto3.session.Session(region_name=region)
    table = session.resource("dynamodb").Table(TABLE_NAME)

    decisions = {}
    scan_kwargs = {
        "FilterExpression": "SK = :sk",
        "ExpressionAttributeValues": {":sk": "DECISION"},
        "ProjectionExpression": "order_id, outcome",
    }
    while True:
        response = table.scan(**scan_kwargs)
        for item in response["Items"]:
            decisions[item["order_id"]] = item["outcome"]
        if "LastEvaluatedKey" not in response:
            break
        scan_kwargs["ExclusiveStartKey"] = response["LastEvaluatedKey"]
    return decisions


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--region", default="eu-north-1")
    args = parser.parse_args()

    print("Loading hidden ground truth from data/orders.jsonl.gz...")
    truth = _load_ground_truth()

    print("Scanning DECISION items from DynamoDB...")
    decisions = _load_decisions(args.region)

    outcome_counts = Counter()
    tp = fp = tn = fn = 0
    failure_type_total = Counter()
    failure_type_caught = Counter()
    total_processed = 0

    for order_id, outcome in decisions.items():
        if order_id not in truth:
            continue
        total_processed += 1
        outcome_counts[outcome] += 1

        completed, failure_type = truth[order_id]
        flagged = outcome in FLAGGED_OUTCOMES

        if not completed:
            if flagged:
                tp += 1
            else:
                fn += 1
            if failure_type:
                failure_type_total[failure_type] += 1
                if flagged:
                    failure_type_caught[failure_type] += 1
        else:
            if flagged:
                fp += 1
            else:
                tn += 1

    recall = tp / (tp + fn) if (tp + fn) else float("nan")
    fpr = fp / (fp + tn) if (fp + tn) else float("nan")

    print()
    print(f"Total processed:      {total_processed}")
    print()
    print(f"Recall on failures:   {recall:.1%}  ({tp}/{tp + fn} failed orders flagged)")
    print(f"False-positive rate:  {fpr:.1%}  ({fp}/{fp + tn} completed orders flagged)")
    print()
    print("Tier split:")
    for tier in ("AUTO_APPROVE", "MANUAL_REVIEW", "DECLINE"):
        n = outcome_counts.get(tier, 0)
        pct = n / total_processed if total_processed else 0
        print(f"  {tier:<15} {n:>6}  ({pct:.1%})")
    print()
    print("Recall by failure type:")
    for ft in FAILURE_TYPES:
        total = failure_type_total.get(ft, 0)
        caught = failure_type_caught.get(ft, 0)
        if total == 0:
            print(f"  {ft:<16} n/a (0 in sample)")
        else:
            print(f"  {ft:<16} {caught / total:.1%}  ({caught}/{total})")


if __name__ == "__main__":
    main()
