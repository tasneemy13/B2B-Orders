import os
import time
from decimal import Decimal

import boto3
from boto3.dynamodb.types import TypeDeserializer

RULE_VERSION = os.environ.get("RULE_VERSION", "unknown")
TABLE_NAME = os.environ["TABLE_NAME"]

_table = boto3.resource("dynamodb").Table(TABLE_NAME)
_deserializer = TypeDeserializer()


def _to_decimal(value):
    # The DynamoDB resource API rejects native floats outright ("Float
    # types are not supported. Use Decimal types instead."), so every
    # float produced by the scoring math has to be converted before
    # put_item -- round()/division above all yield floats, not Decimals.
    if isinstance(value, float):
        return Decimal(str(value))
    if isinstance(value, dict):
        return {key: _to_decimal(val) for key, val in value.items()}
    if isinstance(value, list):
        return [_to_decimal(val) for val in value]
    return value


def handler(event, context):
    for record in event.get("Records", []):
        # Belt-and-braces: the event source mapping filter already restricts
        # us to INSERT + SK == "ORDER", but a stale/replayed record should
        # never be able to write a bogus DECISION item.
        if record.get("eventName") != "INSERT":
            continue

        new_image = record.get("dynamodb", {}).get("NewImage")
        if not new_image:
            continue

        order = _deserialize(new_image)
        if order.get("SK") != "ORDER":
            continue

        order_id = _order_id(order)
        scores = _score_order(order)
        item = _to_decimal(_build_decision_item(order_id, scores, context.aws_request_id))
        _table.put_item(Item=item)

    return {"statusCode": 200}


def _deserialize(image):
    return {key: _deserializer.deserialize(value) for key, value in image.items()}


def _order_id(order):
    return order.get("order_id") or order["PK"].split("#", 1)[1]


def _clamp(value, low=0.0, high=1.0):
    return max(low, min(high, value))


# ---------------------------------------------------------------------------
# Three independent considerations. Each returns a 0-1 score (1 = lowest
# risk) plus the raw signals it was computed from, so the DECISION item
# carries a full breakdown, not just a black-box number.
# ---------------------------------------------------------------------------
def _score_retailer_standing(order):
    reliability = float(order.get("retailer_reliability_score", 0.5))
    is_serial_canceller = bool(order.get("retailer_is_serial_canceller", False))

    score = reliability - (0.3 if is_serial_canceller else 0.0)

    return {
        "score": round(_clamp(score), 4),
        "signals": {
            "retailer_reliability_score": reliability,
            "retailer_is_serial_canceller": is_serial_canceller,
        },
    }


def _score_fulfilment_risk(order):
    base_refusal_rate = float(order.get("area_base_refusal_rate", 0.05))
    congestion_index = float(order.get("area_traffic_congestion_index", 0.0))
    address_mismatch = order.get("area_id") is not None and order.get(
        "area_id"
    ) != order.get("retailer_home_area_id")

    risk = base_refusal_rate + (0.05 * congestion_index) + (0.15 if address_mismatch else 0.0)

    return {
        "score": round(_clamp(1.0 - risk), 4),
        "signals": {
            "area_base_refusal_rate": base_refusal_rate,
            "area_traffic_congestion_index": congestion_index,
            "address_mismatch": address_mismatch,
        },
    }


def _score_order_shape(order):
    value_zscore = float(order.get("value_zscore_vs_retailer_history", 0.0))
    gap_days = order.get("gap_days_since_prior_order")
    order_value = float(order.get("order_value_egp", 0.0))

    # Penalize only outlier baskets (|z| beyond ~1.5 sigma), scaled by how
    # far out they sit.
    anomaly_penalty = 0.15 * abs(value_zscore) if abs(value_zscore) > 1.5 else 0.0

    return {
        "score": round(_clamp(1.0 - anomaly_penalty), 4),
        "signals": {
            "value_zscore_vs_retailer_history": value_zscore,
            "gap_days_since_prior_order": gap_days,
            "order_value_egp": order_value,
        },
    }


def _score_order(order):
    retailer_standing = _score_retailer_standing(order)
    fulfilment_risk = _score_fulfilment_risk(order)
    order_shape = _score_order_shape(order)

    composite = round(
        (retailer_standing["score"] + fulfilment_risk["score"] + order_shape["score"]) / 3,
        4,
    )

    return {
        "retailer_standing": retailer_standing,
        "fulfilment_risk": fulfilment_risk,
        "order_shape": order_shape,
        "composite_score": composite,
    }


def _outcome_for(composite_score):
    if composite_score >= 0.7:
        return "AUTO_APPROVE"
    if composite_score >= 0.4:
        return "MANUAL_REVIEW"
    return "DECLINE"


def _build_decision_item(order_id, scores, request_id):
    return {
        "PK": f"ORDER#{order_id}",
        "SK": "DECISION",
        "order_id": order_id,
        "outcome": _outcome_for(scores["composite_score"]),
        "composite_score": scores["composite_score"],
        "scores": {
            "retailer_standing": scores["retailer_standing"],
            "fulfilment_risk": scores["fulfilment_risk"],
            "order_shape": scores["order_shape"],
        },
        "rule_version": RULE_VERSION,
        "request_id": request_id,
        "decided_at": int(time.time() * 1000),
    }
