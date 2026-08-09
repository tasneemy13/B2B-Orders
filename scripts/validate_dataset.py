#!/usr/bin/env python3
"""Sanity/consistency checks for the generated dataset. Not exhaustive -- spot-checks
the invariants that matter most: retailer aggregates vs. their own order history,
line_total_egp/order_value_egp arithmetic, payment-attempt/failure_type coherence,
device_id sharing for GHOST_ACCOUNT, and the retailer order-count concentration."""

import argparse
import json
import os
import statistics
from collections import defaultdict


def load_jsonl(path):
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                yield json.loads(line)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", default="data")
    args = ap.parse_args()

    d = args.dir
    retailers = {r["retailer_id"]: r for r in load_jsonl(os.path.join(d, "retailers.jsonl"))}
    skus = {s["sku_id"]: s for s in load_jsonl(os.path.join(d, "skus.jsonl"))}
    areas = {a["area_id"]: a for a in load_jsonl(os.path.join(d, "delivery_areas.jsonl"))}

    orders_by_retailer = defaultdict(list)
    n_orders = 0
    order_ids = set()
    status_counts = defaultdict(int)
    failure_type_counts = defaultdict(int)
    n_failed = 0
    banned_fields_hits = 0
    for o in load_jsonl(os.path.join(d, "orders.jsonl")):
        n_orders += 1
        order_ids.add(o["order_id"])
        orders_by_retailer[o["retailer_id"]].append(o)
        status_counts[o["status"]] += 1

        for banned in ("risk_score", "decision", "review_outcome"):
            if banned in o:
                banned_fields_hits += 1
                print(f"BANNED FIELD present: {banned} on {o['order_id']}")
        if o["status"] != "PENDING":
            print(f"BAD status (must be PENDING): {o['order_id']} = {o['status']}")

        if not o["order_completed"]:
            n_failed += 1
            failure_type_counts[o["failure_type"]] += 1
        elif o["failure_type"] is not None:
            print(f"INCOHERENT: order_completed=True but failure_type set: {o['order_id']}")

        # line items must reconcile exactly (to the cent)
        for it in o["items"]:
            expected_line = round(it["qty_cases"] * it["case_price_egp"], 2)
            if abs(expected_line - it["line_total_egp"]) > 0.01:
                print(f"MISMATCH line_total: {o['order_id']} {it['sku_id']} "
                      f"{it['qty_cases']}*{it['case_price_egp']}={expected_line} != {it['line_total_egp']}")
        line_sum = round(sum(it["line_total_egp"] for it in o["items"]), 2)
        if abs(line_sum - o["order_value_egp"]) > 0.01:
            print(f"MISMATCH order_value vs items: {o['order_id']} {line_sum} != {o['order_value_egp']}")

        if o["retailer_id"] not in retailers:
            print(f"BAD retailer ref: {o['order_id']}")
        if o["area_id"] not in areas:
            print(f"BAD area ref: {o['order_id']}")
        for it in o["items"]:
            if it["sku_id"] not in skus:
                print(f"BAD sku ref: {o['order_id']} {it['sku_id']}")

        if o["failure_type"] == "ADDRESS_ANOMALY" and o["area_id"] == o["retailer_home_area_id"]:
            print(f"INCOHERENT ADDRESS_ANOMALY without mismatch: {o['order_id']}")
        if o["failure_type"] != "ADDRESS_ANOMALY" and o["area_id"] != o["retailer_home_area_id"]:
            print(f"UNEXPECTED area mismatch outside ADDRESS_ANOMALY: {o['order_id']}")

        if o["device_id"] != retailers.get(o["retailer_id"], {}).get("device_id"):
            print(f"MISMATCH device_id vs retailer: {o['order_id']}")

    payment_by_order = defaultdict(list)
    for p in load_jsonl(os.path.join(d, "payment_attempts.jsonl")):
        payment_by_order[p["order_id"]].append(p)
        if p["order_id"] not in order_ids:
            print(f"BAD payment->order ref: {p['order_id']}")

    # PAYMENT_CASCADE orders must show an all-failed payment history
    for o in load_jsonl(os.path.join(d, "orders.jsonl")):
        if o["failure_type"] == "PAYMENT_CASCADE":
            atts = payment_by_order.get(o["order_id"], [])
            if not atts or any(a["status"] == "success" for a in atts):
                print(f"INCOHERENT PAYMENT_CASCADE without all-failed attempts: {o['order_id']}")

    # GHOST_ACCOUNT fingerprint: device_id must be shared by >=3 distinct retailers
    device_to_retailers = defaultdict(set)
    for r in retailers.values():
        device_to_retailers[r["device_id"]].add(r["retailer_id"])
    n_ghost_orders_checked = 0
    n_ghost_bad = 0
    for o in load_jsonl(os.path.join(d, "orders.jsonl")):
        if o["failure_type"] == "GHOST_ACCOUNT":
            n_ghost_orders_checked += 1
            shared = device_to_retailers[o["device_id"]]
            if len(shared) < 3:
                n_ghost_bad += 1
                print(f"INCOHERENT GHOST_ACCOUNT device not shared by >=3 retailers: {o['order_id']}")

    n_mismatch_agg = 0
    for rid, r in retailers.items():
        orders = sorted(orders_by_retailer[rid], key=lambda o: o["order_datetime"])
        completed_vals = [o["order_value_egp"] for o in orders if o["order_completed"]]
        expected_ltv = round(sum(completed_vals), 2)
        if r["total_orders_placed"] != len(orders):
            print(f"MISMATCH order count: {rid} {r['total_orders_placed']} != {len(orders)}")
            n_mismatch_agg += 1
        if abs(r["lifetime_value_egp"] - expected_ltv) > 0.05:
            print(f"MISMATCH lifetime_value: {rid} {r['lifetime_value_egp']} != {expected_ltv}")
            n_mismatch_agg += 1
        if len(orders) >= 2:
            gaps = []
            for a, b in zip(orders, orders[1:]):
                from datetime import datetime
                ga = datetime.fromisoformat(a["order_datetime"])
                gb = datetime.fromisoformat(b["order_datetime"])
                gaps.append((gb - ga).total_seconds() / 86400.0)
            expected_avg_gap = round(statistics.mean(gaps), 2)
            if r["avg_order_gap_days"] is not None and abs(r["avg_order_gap_days"] - expected_avg_gap) > 0.05:
                print(f"MISMATCH avg_gap: {rid} {r['avg_order_gap_days']} != {expected_avg_gap}")
                n_mismatch_agg += 1

    print("\n--- summary ---")
    print("orders:", n_orders)
    print("retailers:", len(retailers))
    print("skus:", len(skus))
    print("areas:", len(areas))
    print("banned decision fields found:", banned_fields_hits)
    print("status distribution:", dict(status_counts))
    print("aggregate mismatches:", n_mismatch_agg)
    print(f"failed orders: {n_failed} ({n_failed/n_orders:.2%})")
    print("failure_type distribution (share of failed):")
    for ft, c in sorted(failure_type_counts.items(), key=lambda x: -x[1]):
        print(f"  {ft:18s} {c:6d}  {c/n_failed:.1%}")
    print(f"ghost-account orders checked: {n_ghost_orders_checked}, bad fingerprint: {n_ghost_bad}")

    vals = [o["order_value_egp"] for o in load_jsonl(os.path.join(d, "orders.jsonl"))]
    vals.sort()
    n = len(vals)
    top5pct_share = sum(vals[int(n * 0.95):]) / sum(vals)
    print(f"order value: min={vals[0]:.2f} median={vals[n//2]:.2f} p95={vals[int(n*0.95)]:.2f} max={vals[-1]:.2f}")
    print(f"top-5%-of-orders value share: {top5pct_share:.2%}")

    order_counts = sorted((r["total_orders_placed"] for r in retailers.values()), reverse=True)
    total_orders_via_retailers = sum(order_counts)
    top20 = sum(order_counts[: max(1, len(order_counts) // 5)])
    print(f"top-20%-of-retailers order-COUNT share: {top20/total_orders_via_retailers:.2%}  (target ~70%)")

    r_totals = sorted((r["lifetime_value_egp"] for r in retailers.values()), reverse=True)
    total = sum(r_totals) or 1
    top10pct = sum(r_totals[: max(1, len(r_totals) // 10)])
    print(f"top-10%-of-retailers LTV share: {top10pct/total:.2%}")


if __name__ == "__main__":
    main()
