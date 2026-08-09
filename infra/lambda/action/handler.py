import os
import time

import boto3
from boto3.dynamodb.types import TypeDeserializer

TABLE_NAME = os.environ["TABLE_NAME"]

_table = boto3.resource("dynamodb").Table(TABLE_NAME)
_deserializer = TypeDeserializer()

_ACTION_FOR_OUTCOME = {
    "AUTO_APPROVE": "RELEASE_TO_FULFILMENT",
    "MANUAL_REVIEW": "QUEUE_FOR_REVIEW",
    "DECLINE": "NOTIFY_DECLINE",
}


def handler(event, context):
    for record in event.get("Records", []):
        # Same belt-and-braces check as the decision engine: the event
        # source mapping filter already restricts us to INSERT + SK ==
        # "DECISION".
        if record.get("eventName") != "INSERT":
            continue

        new_image = record.get("dynamodb", {}).get("NewImage")
        if not new_image:
            continue

        decision = _deserialize(new_image)
        if decision.get("SK") != "DECISION":
            continue

        pk = decision["PK"]
        order_id = decision.get("order_id") or pk.split("#", 1)[1]

        order = _table.get_item(Key={"PK": pk, "SK": "ORDER"}).get("Item")
        if order is None:
            # The ORDER item must exist before its DECISION does (that's
            # what triggered the decision engine in the first place); if
            # it's missing here, there's nothing safe to act on.
            continue

        _table.put_item(
            Item=_build_action_item(order_id, order, decision, context.aws_request_id)
        )

    return {"statusCode": 200}


def _deserialize(image):
    return {key: _deserializer.deserialize(value) for key, value in image.items()}


def _build_action_item(order_id, order, decision, request_id):
    outcome = decision.get("outcome")

    return {
        "PK": f"ORDER#{order_id}",
        "SK": "ACTION",
        "order_id": order_id,
        "action_type": _ACTION_FOR_OUTCOME.get(outcome, "QUEUE_FOR_REVIEW"),
        "based_on_outcome": outcome,
        "based_on_composite_score": decision.get("composite_score"),
        "rule_version": decision.get("rule_version"),
        "request_id": request_id,
        "acted_at": int(time.time() * 1000),
    }
