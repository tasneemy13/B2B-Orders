# Architecture

Single DynamoDB table, append-only (`PK = ORDER#<order_id>`, `SK = ORDER |
DECISION | ACTION`), driven end-to-end by its own DynamoDB Stream. Two
Lambdas each subscribe to the same stream but are filtered to opposite
halves of it, which is what turns one table into a two-stage pipeline
without a queue or state machine in between:

- `DecisionEngineFunction` only sees `INSERT` events where the new item's
  `SK == "ORDER"`.
- `ActionFunction` only sees `INSERT` events where the new item's
  `SK == "DECISION"`.

Each function's own writes carry a different `SK` than what it's filtered
on, so nothing re-triggers itself, and an `ACTION` write matches neither
filter, which is what stops the chain.

```mermaid
flowchart LR
    seed["load_to_dynamo.py<br/>(streams orders.jsonl.gz)"] -->|PutItem<br/>SK=ORDER| table[("DynamoDB<br/>orders table")]

    table -->|"Stream: INSERT<br/>filter SK=ORDER"| decision["DecisionEngineFunction<br/>(scores order, writes DECISION)"]
    decision -->|PutItem<br/>SK=DECISION| table

    table -->|"Stream: INSERT<br/>filter SK=DECISION"| action["ActionFunction<br/>(reads ORDER, writes ACTION)"]
    action -->|PutItem<br/>SK=ACTION| table

    decision -.->|"batch fails all retries"| decisionDLQ[["DecisionEngineDLQ<br/>(SQS, 14d retention)"]]
    action -.->|"batch fails all retries"| actionDLQ[["ActionDLQ<br/>(SQS, 14d retention)"]]
```

## Why the loop stops

Tracing one order's writes through the filters:

1. `ORDER` item written -> matches `DecisionEngineFunction`'s filter only.
2. `DECISION` item written -> matches `ActionFunction`'s filter only
   (`DecisionEngineFunction`'s own write doesn't match its own filter,
   since `SK == "DECISION" != "ORDER"`).
3. `ACTION` item written -> matches neither filter -> chain stops.

`eventName == "INSERT"` is pinned explicitly on both event source mappings,
even though the table is append-only today, so a future `MODIFY`/`REMOVE`
on these items (TTL expiry, manual fix-up, a reload of an already-loaded
`order_id`) can never re-enter the pipeline. This is also why reloading an
`order_id` that's already in the table is a no-op for the pipeline: DynamoDB
Streams records that as `MODIFY`, not `INSERT`, so neither Lambda fires.

## Failure handling

Each event source mapping has `retry_attempts=3` and `bisect_batch_on_error=True`
(narrows a failing batch down instead of retrying/discarding it whole), plus
`report_batch_item_failures=True` so only the records that actually failed
are retried, not the whole batch. A batch that still fails after retries is
shipped to that function's DLQ (`on_failure` destination) rather than
silently dropped or retried forever.
