import os
import time
from decimal import Decimal

import boto3
from boto3.dynamodb.types import TypeDeserializer

RULE_VERSION = os.environ.get("RULE_VERSION", "unknown")
TABLE_NAME = os.environ["TABLE_NAME"]

# "Long clean delivery history and low cancel rate" -- an established
# retailer we shouldn't auto-decline on the strength of one order, even a
# bad-looking one. total_orders_placed >= 10 is roughly the population's
# top quartile (median is 5); completion_rate >= 0.9 is above the median
# (0.96) but well clear of the bottom quartile (0.83) -- selects ~21% of
# retailers as a real established/clean segment rather than most of them.
GOOD_STANDING_MIN_ORDERS = 10
GOOD_STANDING_MIN_COMPLETION_RATE = 0.9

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
    device_retailer_count = int(order.get("device_retailer_count", 1))
    is_new_retailer = bool(order.get("is_new_retailer", False))
    total_orders_placed = int(order.get("retailer_total_orders_placed", 0))
    completion_rate = float(order.get("retailer_completion_rate", 1.0))

    # Ghost-account ring: device_id shared across >=3 retailers is *not* by
    # itself unusual (retailers legitimately share devices) -- ~28% of all
    # orders come from such retailers. What's actually rare is a shared
    # device on that retailer's very first order (32% of that intersection
    # is a confirmed ghost account vs. 0% when it isn't a first order), so
    # this only fires on the combination, not the ring size alone.
    is_ghost_ring_signal = device_retailer_count >= 3 and is_new_retailer

    is_good_standing = (
        not is_serial_canceller
        and total_orders_placed >= GOOD_STANDING_MIN_ORDERS
        and completion_rate >= GOOD_STANDING_MIN_COMPLETION_RATE
    )

    if is_ghost_ring_signal:
        score = 0.05
    elif is_serial_canceller:
        # is_serial_canceller is a retailer-level trait, not a per-order
        # one -- it's true on every single order that retailer ever
        # places, including the 40-70% of their history that completes
        # just fine. A -0.5 flat penalty was inheriting the full weight
        # of the retailer's track record onto each individual order and
        # flagging almost all of them; -0.15 keeps it as a modest prior
        # that only tips the outcome when it stacks with a real per-order
        # risk factor elsewhere (fulfilment_risk, order_shape), rather
        # than deciding the outcome on its own.
        score = reliability - 0.15
    else:
        score = reliability

    return {
        "score": round(_clamp(score), 4),
        "signals": {
            "retailer_reliability_score": reliability,
            "retailer_is_serial_canceller": is_serial_canceller,
            "device_retailer_count": device_retailer_count,
            "is_new_retailer": is_new_retailer,
            "is_ghost_ring_signal": is_ghost_ring_signal,
            "retailer_total_orders_placed": total_orders_placed,
            "retailer_completion_rate": completion_rate,
            "is_good_standing_retailer": is_good_standing,
        },
    }


def _score_fulfilment_risk(order):
    base_refusal_rate = float(order.get("area_base_refusal_rate", 0.05))
    congestion_index = float(order.get("area_traffic_congestion_index", 0.0))
    address_mismatch = order.get("area_id") is not None and order.get(
        "area_id"
    ) != order.get("retailer_home_area_id")
    is_cash_or_cod = order.get("payment_method") in ("cash", "cod")

    if address_mismatch:
        # In the population, area_id != retailer_home_area_id occurs on
        # 100% of ADDRESS_ANOMALY orders and 0.0% of everything else --
        # close enough to deterministic to score as a near-certain risk
        # rather than a small additive nudge.
        score = 0.1
    else:
        # base_refusal_rate/congestion barely vary between failed and
        # completed orders (both cluster tightly around the same mean), so
        # they're kept as a weak base signal; cash/COD is a mild extra
        # nudge toward REFUSAL, which the dataset design treats as
        # genuinely hard to predict rather than a hard rule.
        risk = base_refusal_rate + (0.05 * congestion_index) + (0.05 if is_cash_or_cod else 0.0)
        score = 1.0 - risk

    return {
        "score": round(_clamp(score), 4),
        "signals": {
            "area_base_refusal_rate": base_refusal_rate,
            "area_traffic_congestion_index": congestion_index,
            "address_mismatch": address_mismatch,
            "is_cash_or_cod": is_cash_or_cod,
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

    component_scores = (
        retailer_standing["score"],
        fulfilment_risk["score"],
        order_shape["score"],
    )
    # A flat average let any single strong risk signal get diluted to 1/3
    # strength -- a ghost-ring or address-mismatch order with two ordinary
    # components would still average out to AUTO_APPROVE. Blending in the
    # worst component gives one bad signal enough weight to actually flip
    # the outcome, while the average term still rewards orders that are
    # bad on more than one axis.
    composite = round((min(component_scores) + sum(component_scores) / 3) / 2, 4)

    return {
        "retailer_standing": retailer_standing,
        "fulfilment_risk": fulfilment_risk,
        "order_shape": order_shape,
        "composite_score": composite,
    }


def _outcome_for(composite_score, is_good_standing=False):
    if composite_score >= 0.6:
        return "AUTO_APPROVE"
    if composite_score >= 0.3:
        return "MANUAL_REVIEW"
    # An established, low-cancel-rate retailer is never auto-declined on
    # the strength of a single order, however bad it scores -- worst case
    # it goes to a human for review.
    if is_good_standing:
        return "MANUAL_REVIEW"
    return "DECLINE"


def _build_decision_item(order_id, scores, request_id):
    is_good_standing = scores["retailer_standing"]["signals"]["is_good_standing_retailer"]
    return {
        "PK": f"ORDER#{order_id}",
        "SK": "DECISION",
        "order_id": order_id,
        "outcome": _outcome_for(scores["composite_score"], is_good_standing),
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
