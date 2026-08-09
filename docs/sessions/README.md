# Build arc

This is the spec-first history of the project: what the original design got
wrong, and the corrections that actually mattered. It exists so a future
reader doesn't have to reconstruct *why* the code looks the way it does from
diffs alone.

The spec was written first (`DATA.md` / the CDK stack design), then built,
then corrected against reality as each gap surfaced in testing. Five
corrections mattered enough to change the shipped design:

## (a) The first dataset generator baked the answer into the question

**2026-08-06.** The initial `scripts/generate_dataset.py` run produced orders
that already carried `risk_score`, `decision`, and `review_outcome` fields
computed at generation time. That's backwards for what this dataset is for:
if the decision engine can read a stored `risk_score` off the order, it
isn't a decision engine, it's a lookup table, and there's no way to
evaluate whether the *engine's own* scoring logic works.

Fixed by changing the generator's contract: every order lands as a
pre-decision snapshot — `status: "PENDING"`, no `risk_score`/`decision`/
`review_outcome` at all. The generator's real output for evaluation purposes
is the *hidden* ground truth (`order_completed`, `failure_type`), which the
decision engine never sees and only `scripts/measure_accuracy.py` reads,
after the fact, by rejoining on `order_id`. See `DATA.md`: "This is a
pre-decision snapshot, not a decisioned dataset."

## (b) 95,957 orders against a 100,000-record floor

**2026-08-06.** The first full generation run undershot the target: personal
per-retailer restocking rhythms (Gamma-distributed inter-order gaps) are a
stochastic point process, and the naive parameterization landed short of the
100k floor.

Fixed by calibrating rhythms analytically with a ~12% inflation factor to
absorb the point process's natural undershoot, rather than re-rolling seeds
until a run happened to clear the floor. The dataset now reliably produces
105,000+ orders (112,592 in the current generation) from the same seed every
time. See `DATA.md`, "Personal restocking rhythm."

## (c) GHOST_ACCOUNT recall was 0% because the engine never saw `device_id`

**2026-08-09.** After the first live deploy, `measure_accuracy.py` showed
6.6% recall on failures overall, and 0.0% specifically on GHOST_ACCOUNT —
not low, exactly zero. The cause: `load_to_dynamo.py` never wrote anything
device-related onto the ORDER item, so the decision engine had no way to
detect a device shared across retailers, which is the *entire* fingerprint
DATA.md defines for that failure type ("the shared `device_id` is the only
tell... no single order's fields give it away").

Fixed in two parts. `load_to_dynamo.py` now precomputes
`device_retailer_count` — the number of distinct `retailer_id`s sharing a
`device_id` — from `retailers.jsonl` before any orders are read, and writes
it onto every order. But device sharing alone isn't a clean per-order
signal: ~28% of *all* orders come from a ring-member retailer, since sharing
a device is a retailer-level trait, not a per-order one — flagging on ring
size alone would have manufactured a huge false-positive rate. The decision
engine combines it with `is_new_retailer` (the order is that retailer's
first): that intersection is 32.3% GHOST_ACCOUNT in the data, versus 0.0%
outside it, so the engine only fires on the combination.

## (d) `--limit` sampled the first N rows, biasing to the earliest period

**2026-08-09.** `orders.jsonl.gz` is sorted by `order_datetime`. The first
`--limit 5000` test run showed a 15.8% failure rate against the dataset's
actual ~8% population rate, because GHOST_ACCOUNT is defined as a retailer's
*first* order, and first orders cluster at the start of the timeline as
retailers onboard — so a chronological slice systematically over-represents
it and misrepresents the true failure mix.

Fixed by replacing the "first N rows" read with a seeded reservoir sample
(Algorithm R) over the order stream — a uniform random sample in one
streaming pass, reproducible via `--seed` (default 42). A random 5,000-order
sample came back at 7.9% failures, matching the population rate.

## (e) Lenient thresholds chosen over higher recall

**2026-08-09.** Once (c) and the composite-score dilution bug were fixed,
recall on failures reached 64.2% at the default 0.7/0.4 thresholds — but
false-positive rate was 23.4%, which would mean auto-declining real
retailers at a rate no B2B operator would accept, and every point of
recall gained by lowering the thresholds further costs disproportionately
more manual-review volume, not just more declines.

Swept recall/FPR/decline-rate across three threshold settings on the same
composite scores rather than guessing:

| Setting | auto-approve >= | decline < | Recall | FPR | Decline % |
|---|---|---|---|---|---|
| Lenient | 0.60 | 0.30 | 43.1% | 10.1% | 1.3% |
| Default | 0.70 | 0.40 | 53.3% | 21.7% | 5.6% |
| Aggressive | 0.80 | 0.50 | 74.1% | 50.6% | 6.1% |

Chose Lenient: roughly half the FPR of Default for a 10-point recall
trade-off, and decline rate barely moves between Default and Aggressive
(5.6% -> 6.1%) — the extra "recall" bought by Aggressive is almost entirely
extra manual-review workload, a real recurring operational cost, not extra
declines caught. Also added a hard floor alongside this: an established
retailer (>=10 orders placed, >=90% completion rate, not a serial canceller)
is capped at MANUAL_REVIEW and can never be auto-declined by a single
bad-looking order, regardless of threshold setting.
