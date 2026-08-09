order-risk-pipeline
===================

Synthetic B2B grocery-distribution dataset (Cairo/Giza, Egypt) for training a
decision engine that decides auto-approve / manual-review / decline on a new
order, predicting whether the order will actually complete (vs. be refused
at the door, cancelled, or fail payment). The dataset itself is a
pre-decision snapshot — every order is `status: "PENDING"` with no
risk_score/decision baked in; `order_completed`/`failure_type` are the
hidden ground-truth labels for training against.

See [DATA.md](DATA.md) for the schema and the design decisions behind it.

```
pip install -r requirements.txt
python3 scripts/generate_dataset.py
python3 scripts/validate_dataset.py --dir data
```
