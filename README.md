# Order Risk Pipeline

An event-driven decisioning pipeline on AWS for a B2B grocery distribution
business in Egypt. New orders are scored automatically and routed to
auto-approve, manual review, or decline; a second trigger then acts on that
decision.

Built end-to-end with Claude Code. Runs inside the AWS free-tier allowances.

---

## 1 · The problem I chose to solve

The brief's example was fraud detection. I looked at the business first.

MaxAB is B2B, not B2C — the customers are kiosks, baqalas and mini-markets
restocking on a rhythm, not households doing a weekly shop. And the majority of
orders are cash on delivery.

That changes what "risk" means. In card-not-present retail the expensive
failure is a stolen card. In COD B2B distribution the expensive failure is a
**van arriving at a shop that refuses the order** — you have paid for picking,
packing, vehicle time and fuel, and you get nothing back except stock that may
not be resellable if it is chilled.

So this is not a fraud engine. It is an **order-risk engine**, and what it
predicts is whether an order will complete. Card fraud, promo farming and
doorstep refusal all fail the same way commercially, so they share one label.

Three consequences worth naming:

- Velocity inverts. In electronics, four orders in a week is alarming; for a
  restocking shop it is normal. The signal is a *break in rhythm*, not raw
  frequency.
- "High-resale category" is meaningless here. A shop buying 40 tins of formula
  is the business model, not a red flag. What matters is *deviation from that
  shop's own history*.
- Chargebacks are a weak signal in a COD market, so refusal and cancellation
  history carry the weight instead.

---

## 2 · Architecture

See `docs/architecture.md` for the Mermaid source, and the attached PNG.

**Flow:** an order is written to DynamoDB → the change stream fires → the
decision Lambda scores it and appends a DECISION item → that write fires the
stream again → the action Lambda reads the order and appends an ACTION item →
nothing further fires.

### Single-table design

| PK | SK | Contents |
|---|---|---|
| `ORDER#<order_id>` | `ORDER` | the order as placed |
| `ORDER#<order_id>` | `DECISION` | tier, per-consideration scores, rule version, request ID |
| `ORDER#<order_id>` | `ACTION` | downstream action taken |

Append-only. Nothing is ever overwritten, so **lineage is the data model**
rather than a separate audit log. Any decision can be reconstructed months
later: which signals fired, what each contributed, which rule version ran.

### Preventing the write-loop

Both Lambdas subscribe to the same stream, and each one's write is itself a
stream event. Without gating, the decision Lambda would re-trigger itself
indefinitely and exhaust the Lambda free-tier allowance within minutes.

Event source mapping filters solve this at the infrastructure layer rather than
with a guard clause in the handler:

```
Decision Lambda  → fires only on SK = "ORDER"
Action Lambda    → fires only on SK = "DECISION"
```

The decision Lambda cannot see its own DECISION writes; the action Lambda's
ACTION writes match no filter at all, so the chain terminates. Filtering at the
event source also means unmatched records never invoke a function, so they cost
nothing.

---

## 3 · Store choice: why DynamoDB

The brief asks for a justification on cost, latency and access pattern. The
trigger requirement narrows this more than it first appears.

**Access pattern.** The decision Lambda reads exactly three items by primary
key — the order, the retailer, the delivery area — and writes one. No scans, no
joins, no ad-hoc filtering. That is a key-value workload.

**S3 + Athena** is the cheapest option at scale and the best for analytics, but
S3 events fire per *object*, not per record. Getting 112,000 triggers would
require 112,000 objects, and Athena cannot do the read-modify-write the second
trigger needs. It is an analytics store being asked to be a transactional one.

**RDS** gives SQL and joins, but has no native change-stream to Lambda. It would
need polling or DMS bolted on — more cost, more latency, more failure surface —
and it is not in the always-free allowances.

**DynamoDB Streams** is native change data capture with no polling
infrastructure and sub-second latency, which is what an event-driven pipeline
actually needs.

**The trade-off I am accepting:** DynamoDB is the wrong choice if the real
requirement is ad-hoc analytical querying. The production answer is a hybrid —
DynamoDB on the hot decision path, with a scheduled export to S3 in Parquet for
Athena-based analysis of decision quality over time.

**One deliberate denormalisation:** `gap_days_since_prior_order` is precomputed
at write time rather than derived by querying the retailer's order history. This
removes the need for a secondary index and keeps every invocation to pure point
reads. It would go stale if orders arrived out of order, which is acceptable for
a seeded dataset and would not be in production.

---

## 4 · The decision

Three independent considerations, each producing a 0–100 subscore. They are
kept separate rather than collapsed into one number so that lineage shows
*which* dimension drove the outcome.

**1 · Retailer standing** — account age, delivered order count, cancel rate,
prior refusals, verification status.

**2 · Fulfilment risk** — new delivery address, area's historical refusal rate,
break in the shop's ordering rhythm, perishable share of the basket, payment
method.

**3 · Order shape** — value relative to that shop's own average, quantity jump
against its historical maximum, whether it is a new shop with no baseline.

Combined: `risk = 0.35 × standing + 0.40 × fulfilment + 0.25 × shape`

Fulfilment carries the most weight because refusal is both the most common and
the most expensive failure.

**Tiers:** ≥ 70 decline · 40–69 manual review · < 40 auto-approve

### Three refinements that are commercial rather than statistical

- **Payment branches before scoring.** COD orders take a baseline and skip card
  checks entirely; a null card field is not treated as zero risk. Roughly 85% of
  orders have no card signals at all, and handling that explicitly rather than
  defaulting to zero is the difference between a working engine and one that
  silently approves everything.
- **Value-weighted thresholds.** A 200 EGP order and a 15,000 EGP order at the
  same score are not the same decision. Above a value threshold the review bar
  drops — a phone call is cheaper than a refusal.
- **Established shops are never auto-declined.** A retailer with a long clean
  history is capped at manual review regardless of score. The cost of wrongly
  declining a good customer is permanent; the cost of a phone call is not. A
  model's output is not the same thing as a business decision.

Every threshold and weight lives in one config block under `RULE_VERSION`,
written into each decision's lineage so rule versions can be compared later.

---

## 5 · The second trigger

Reads the DECISION item, then reads the order and acts:

- **Auto-approve** → `RELEASE_TO_FULFILMENT`
- **Manual review** → queued for ops to call the shop before dispatch
- **Decline** → order closed out with reason

Verified end to end in CloudWatch: order `ORD-0075774` produced a DECISION item
(request `e5d8a0d4…`, AUTO_APPROVE) which in turn triggered the action Lambda
(request `e81b1293…`, RELEASE_TO_FULFILMENT). Both invocations clean.

---

## 6 · The dataset

112,592 orders, 8,000 retailers, 1,200 SKUs, 60 delivery areas, 21,119 payment
attempts. Generated by `scripts/generate_dataset.py`, seeded for
reproducibility, validated by an independently written `scripts/validate_dataset.py`.

**Ground truth is hidden from the engine.** Every order carries
`order_completed` and `failure_type`, which the decision Lambda never reads.
They exist so accuracy can be measured after the fact. Critically, the seeded
orders contain no `risk_score` or `decision` field — an earlier version did, and
that would have meant the engine was reading an answer rather than computing one.

**Skew, not uniform randomness:**

| Property | Result |
|---|---|
| Order value | log-normal, p50 ≈ 10.4k, p90 ≈ 36k, p99 ≈ 76k EGP |
| Retailer frequency | Pareto — top 20% place 72% of orders |
| SKU popularity | Zipf |
| Payment mix | 85% cash, 15% card / wallet / transfer |
| Timing | morning ordering peak, per-retailer restocking rhythm |
| Geography | concentrated on Cairo and Giza, thin tail elsewhere |

**Failure types (~8% of orders), each with a real fingerprint in the fields —
not just a label:**

| Type | Share | Fingerprint |
|---|---|---|
| Refusal | 45% | value spike + rhythm break + prior refusals + bad area |
| Ghost account | 20% | <48h old, unverified, promo, device shared across 3–8 accounts |
| Serial cancel | 15% | established shop, cancel rate > 35% |
| Address anomaly | 10% | first use of an address in a different area |
| Payment cascade | 7% | 3+ attempts, do-not-honour, card seen minutes earlier |
| Bulk anomaly | 3% | 8×+ the shop's historical max, thin history |

**Hard negatives (~6%)** — orders that complete successfully while looking
suspicious: the loyal shop's Ramadan stock-up, a genuine second branch opening,
a retailer who cancelled twice in a bad month then recovered. Without these the
dataset is trivially separable and any accuracy figure is meaningless.

---

## 7 · Results

Measured on the full dataset by `scripts/measure_accuracy.py`, which re-joins
every persisted DECISION item against the hidden `order_completed` and
`failure_type` fields. The engine never reads those fields; they are not written
to DynamoDB at all.

| Metric | Value |
|---|---|
| Orders processed | 112,592 |
| Recall on failures | **41.5%** (3,737 / 9,007) |
| False-positive rate | **9.7%** (10,067 / 103,585) |
| Auto-approve | 87.7% |
| Manual review | 11.0% |
| Decline | 1.2% |

### Choosing the operating point

Thresholds were not tuned until the number looked good. Three settings were
measured and one was chosen for a stated reason:

| Setting | Recall | FPR | Decline |
|---|---|---|---|
| **Lenient (deployed)** | 43.1% | 10.1% | 1.3% |
| Default | 53.3% | 21.7% | 5.6% |
| Aggressive | 74.1% | 50.6% | 6.1% |

Default buys ~10 points of recall for ~11 points of false positives, and doubles
the review queue. Every flagged order costs analyst time and a phone call to the
retailer; at 21.7% you are reviewing one order in five, which is a queue rather
than a decision engine. Lenient catches 43% of failures while touching one in
ten. Aggressive is indefensible — half of all clean orders flagged.

### Recall by failure type — including where it fails

| Type | Recall | Why |
|---|---|---|
| Ghost account | 100% | Device shared across retailer accounts is unambiguous |
| Address anomaly | 100% | First use of an address in a new area is structural |
| Bulk anomaly | 100% | Direct z-score outlier on a dimension already scored |
| Serial cancel | 19.6% | Deliberately softened — see below |
| Refusal | 10.8% | Weak per-order signal |
| Payment cascade | 9.5% | Only ~15% of orders have card signals at all |

Two of these are worth being explicit about.

**Serial cancel dropped from 100% to 19.6% on purpose.** Cancel rate is a
*retailer-level* trait, so penalising it fully meant every one of that
retailer's individually clean orders got flagged too. That is what drove the
false-positive rate to 23%. Softening the penalty traded recall on this one type
for a much healthier overall operating point — the right trade, but a trade.

**Refusal is 44% of all failures and the engine catches 10.8% of them.** This is
the honest weakness. A shop that decides at the door not to take an order leaves
very little signal beforehand: the order itself looks ordinary. The signals that
do exist — value spike, rhythm break, area refusal history — are weak
individually and my hand-tuned weights do not combine them well. This is the
clearest case for a trained model, and the labels to train one already exist.

---

## 8 · Cost envelope

Note: AWS replaced the 12-month free tier on 15 July 2025. New accounts get
$100 in credits over 6 months rather than a 12-month trial, so the binding
constraint is the **always-free** monthly allowances, not a trial period.

| Service | Free allowance | This project |
|---|---|---|
| DynamoDB storage | 25 GB | ~340 MB (337,776 items) |
| Lambda invocations | 1M / month | ~225,000 (112,592 × 2) |
| DynamoDB Streams reads | 2.5M / month | ~338,000 |
| CloudWatch logs | 5 GB / month | 7-day retention |

Every figure is comfortably inside the always-free allowance. The largest
consumer is Lambda at roughly 22% of the monthly limit, and that is a one-off
backfill rather than steady state.

Cost controls in place: log retention capped at 7 days in IaC, DynamoDB
on-demand so idle costs nothing, and a $5 budget alarm with credits excluded
from the calculation — a zero-spend budget would read $0.00 indefinitely while
credits silently absorbed the usage.

---

## 9 · Observability and failure handling

- Structured JSON logging on both Lambdas, with the Lambda request ID written
  into every decision record so a log line can be traced to a persisted decision
- SQS dead-letter queues on both functions
- Retry limits and record-age caps on the event source mappings
- CloudWatch log retention capped at 7 days in IaC — the most likely way to
  quietly exceed a free-tier allowance is chatty logging with infinite retention

---

## 10 · Running it

```bash
# Generate the dataset
python3 scripts/generate_dataset.py
python3 scripts/validate_dataset.py

# Deploy
cd infra
cdk bootstrap
cdk deploy

# Load
python3 scripts/load_to_dynamo.py --limit 5000
```

## 11 · Tearing it down

```bash
cd infra
cdk destroy
```

Removes the table, both Lambdas, the event source mappings, the DLQs and the
log groups. The CDK bootstrap bucket is the only residue and can be deleted
manually.

---

## 12 · What I would do differently with more time

- **Replace hand-tuned weights with a trained model.** The labels exist and the
  lineage structure already supports comparing rule versions, so this is a
  natural next step rather than a rewrite.
- **Add the inventory read-and-write.** The action Lambda currently routes; it
  should conditionally decrement stock and divert to backorder on failure.
- **Scheduled S3 export in Parquet** for Athena analysis of decision quality —
  the hybrid I argue for in section 3 but did not build.
- **Custom CloudWatch metrics** on decision distribution and score drift, with
  an alarm if the auto-approve rate moves sharply. A silent shift in the tier
  split is the most likely production failure.
- **Calibrate order values against real MaxAB basket data.** A median of ~10k
  EGP is plausible for a mini-market and high for a kiosk; I would rather check
  than assume.

---

## 13 · Built with Claude Code

The spec (`SEED_SPEC.md`) was written and committed before any code. Sessions,
prompts and diffs are in the commit history.

The most useful correction in the process: the first dataset contained
`risk_score` and `decision` fields computed at generation time. The pipeline
would have run correctly and decided nothing — the answer was already in the
record. Catching that mattered more than any of the code.

Full build narrative and the corrections that mattered: `docs/sessions/README.md`
