#!/usr/bin/env python3
"""
Synthetic dataset generator for a B2B grocery-distribution order-risk pipeline
(Cairo/Giza, Egypt).

Produces five JSONL files:
    delivery_areas.jsonl   ~60 delivery zones around Cairo/Giza
    skus.jsonl              ~1,200 catalogue items, priced by the case
    retailers.jsonl          ~8,000 shops, with lifetime stats derived from
                              their own simulated order history
    orders.jsonl             105,000+ orders over an 18-month window
    payment_attempts.jsonl   attempts for the ~15% of orders paid non-cash

This dataset is a PRE-DECISION snapshot: every order lands with
status="PENDING" and carries no risk_score/decision/review_outcome, because
a downstream decision engine is what computes those, not this generator.
What the generator does provide is the hidden ground truth for training that
engine: order_completed (bool) and failure_type (one of six categories, or
null). Each failure type is produced by an actual generative mechanism with
a real fingerprint in the other fields (a shared device_id across several
retailer accounts, a retailer with a genuine track record of cancellations,
a delivery address that doesn't match the retailer's registered area, a
payment history that never succeeds, an order that's a real outlier against
that retailer's own history) -- not a label slapped on an otherwise-generic
order.

Pipeline (see the functions below in this order):
  1. gen_delivery_areas / gen_skus / gen_retailers -- reference + base data.
  2. assign_ghost_rings -- pre-designates which retailers share a device_id.
  3. simulate_orders -- per-retailer point process. Produces every
     descriptive field (timing, basket, payment attempts, value z-score)
     but leaves every order order_completed=True/failure_type=None. Basket
     value is built ONLY from integer case quantities x the catalogue
     case_price_egp -- there is no post-hoc rescaling, so line_total_egp is
     always exactly qty_cases * case_price_egp and order_value_egp is always
     exactly the sum of the line totals.
  4. assign_outcomes -- a global selection pass (this has to be global, not
     per-retailer, because it is hitting exact population-wide targets) that
     picks which orders fail and why, in a fixed priority order so no order
     is claimed by two categories.
  5. finalize_retailer_aggregates -- retailer summary fields (lifetime
     value, completion rate, ...) are computed by aggregating the final
     orders.jsonl records directly, so they can't drift from what's on disk.

Run with --help for size/seed overrides. Defaults match the assessment spec.
"""

from __future__ import annotations

import argparse
import math
import json
import os
import statistics
from collections import defaultdict
from datetime import datetime, timedelta

import numpy as np

# ============================================================================
# CONFIG
# ============================================================================

DEFAULTS = dict(
    n_retailers=8_000,
    n_skus=1_200,
    n_areas=60,
    n_orders_target=105_000,
    seed=42,
    start_date="2025-02-01",
    months=18,
    out_dir="data",
)

FAILURE_TYPES = [
    "REFUSAL", "GHOST_ACCOUNT", "SERIAL_CANCEL", "ADDRESS_ANOMALY",
    "PAYMENT_CASCADE", "BULK_ANOMALY",
]
FAILURE_RATE = 0.08
FAILURE_TYPE_SHARE = {
    "REFUSAL": 0.45,
    "GHOST_ACCOUNT": 0.20,
    "SERIAL_CANCEL": 0.15,
    "ADDRESS_ANOMALY": 0.10,
    "PAYMENT_CASCADE": 0.07,
    "BULK_ANOMALY": 0.03,
}


# ============================================================================
# NAME / VOCAB POOLS  (synthetic, non-trademarked)
# ============================================================================

FIRST_NAMES = [
    "Mohamed", "Ahmed", "Mahmoud", "Mostafa", "Youssef", "Omar", "Khaled",
    "Amr", "Karim", "Tarek", "Hassan", "Hussein", "Sameh", "Sherif",
    "Ibrahim", "Adel", "Nabil", "Ashraf", "Wael", "Ayman", "Ramy", "Hany",
    "Fatma", "Mona", "Heba", "Nourhan", "Yasmin", "Dina", "Rania", "Amira",
    "Salma", "Nadia", "Reem", "Eman", "Marwa", "Ola", "Sara", "Basma",
]

SHOP_TYPES = [
    "kiosk", "grocery", "mini_market", "supermarket", "cafeteria_supply",
    "pharmacy_adjacent_grocery",
]
SHOP_TYPE_W = [0.20, 0.30, 0.25, 0.10, 0.08, 0.07]

SHOP_WORDS_BY_TYPE = {
    "kiosk": ["Kiosk", "Corner Store", "Quick Stop"],
    "grocery": ["Grocery", "General Store", "Provisions"],
    "mini_market": ["Mini Market", "Family Store", "Convenience Store"],
    "supermarket": ["Supermarket", "Market", "Hypermarket"],
    "cafeteria_supply": ["Cafeteria Supplies", "Food Service Trading"],
    "pharmacy_adjacent_grocery": ["Pharmacy & Grocery", "Health Mart"],
}

AREA_NAMES_CAIRO = [
    "Nasr City", "Heliopolis", "Maadi", "Downtown Cairo", "Zamalek",
    "Shubra", "Ain Shams", "Mokattam", "New Cairo - 1st Settlement",
    "New Cairo - 5th Settlement", "El Nozha", "El Zeitoun", "Abbassia",
    "Helwan", "El Rehab", "Madinaty", "El Marg", "Manshiyet Nasser",
    "El Salam City", "El Matareya", "Sayeda Zeinab", "El Basateen",
    "Obour City", "Badr City", "El Shorouk", "Katameya", "Tagamoa",
    "El Waili", "Hadayek El Kobba", "El Qalaa",
]
AREA_NAMES_GIZA = [
    "Dokki", "Mohandessin", "Agouza", "6th of October", "Sheikh Zayed",
    "El Haram", "Faisal", "Imbaba", "Bulaq El Dakrour", "Giza Square",
    "El Warraq", "El Omraniya", "Kerdasa", "Hadayek El Ahram",
    "El Mounib", "Boulaq", "Nahdet Misr", "Talbeya", "Saft El Laban",
    "El Kawthar", "Abu Rawash", "Ard El Lewa", "El Barageel",
    "Sakiat Mekky", "Zawyet El Aryan", "El Badrasheen", "El Ayat",
    "Hawamdeya", "El Wahat Road", "October Gardens",
]

ZONE_TYPES = ["urban_dense", "urban", "suburban", "satellite_city", "informal"]

SKU_CATEGORIES = {
    # category: (case_price_low, case_price_high, is_perishable_prob, shelf_life_days_range)
    "Beverages": (90, 420, 0.05, (180, 720)),
    "Snacks": (60, 260, 0.05, (90, 365)),
    "Dairy": (110, 480, 0.85, (5, 45)),
    "Bakery": (50, 220, 0.90, (2, 14)),
    "Canned Goods": (95, 380, 0.02, (365, 1095)),
    "Cleaning & Household": (75, 340, 0.01, (365, 1460)),
    "Personal Care": (110, 520, 0.01, (365, 1095)),
    "Cooking Oil & Ghee": (260, 950, 0.05, (180, 540)),
    "Rice & Grains": (180, 700, 0.02, (270, 720)),
    "Pasta": (85, 300, 0.02, (270, 720)),
    "Sugar & Sweeteners": (140, 520, 0.02, (270, 720)),
    "Tea & Coffee": (150, 640, 0.03, (270, 720)),
    "Confectionery": (70, 300, 0.10, (120, 365)),
    "Frozen Foods": (140, 560, 0.95, (60, 270)),
    "Baby Products": (160, 700, 0.02, (365, 730)),
}

BRAND_POOL = [
    "Nile Gold", "Delta Fresh", "Wady Foods", "Sahara Mills", "Cairo Best",
    "El Fayoum Dairy", "Red Sea Snacks", "Nubia Foods", "Marsa Choice",
    "Giza Grain Co", "Beheira Farms", "Alex Naturals", "Levant House",
    "Oasis Pantry", "Palm Valley", "Green Delta", "Suez Trading",
    "Aswan Fresh", "El Minya Co-op", "Sinai Select", "Rosetta Mills",
    "Luxor Harvest", "Damietta Dairy", "Sharqia Farms", "Qena Foods",
]

PRODUCT_NOUNS = {
    "Beverages": ["Cola", "Orange Juice", "Mango Drink", "Bottled Water", "Iced Tea", "Energy Drink", "Soda"],
    "Snacks": ["Potato Chips", "Corn Puffs", "Pretzel Sticks", "Popcorn", "Rice Crackers", "Nut Mix"],
    "Dairy": ["Full Fat Milk", "Yogurt Cup", "Feta Cheese", "Labneh", "Cream Cheese", "Butter"],
    "Bakery": ["Baladi Bread", "Toast Loaf", "Croissant", "Rusk Pack", "Pita Bread"],
    "Canned Goods": ["Fava Beans", "Tomato Paste", "Tuna Can", "Mixed Vegetables", "Chickpeas"],
    "Cleaning & Household": ["Dish Soap", "Laundry Powder", "Floor Cleaner", "Bleach", "Tissue Rolls"],
    "Personal Care": ["Bar Soap", "Shampoo", "Toothpaste", "Razors", "Hand Sanitizer"],
    "Cooking Oil & Ghee": ["Sunflower Oil", "Corn Oil", "Ghee Tin", "Olive Oil"],
    "Rice & Grains": ["White Rice", "Basmati Rice", "Bulgur", "Lentils", "Fava Beans Dry"],
    "Pasta": ["Spaghetti", "Macaroni", "Vermicelli", "Penne"],
    "Sugar & Sweeteners": ["White Sugar", "Brown Sugar", "Honey Jar", "Molasses"],
    "Tea & Coffee": ["Black Tea", "Instant Coffee", "Turkish Coffee", "Green Tea"],
    "Confectionery": ["Chocolate Bar", "Biscuit Pack", "Halawa Tahini", "Candy Bag", "Wafer Pack"],
    "Frozen Foods": ["Frozen Vegetables", "Frozen Chicken", "Frozen Fish", "Ice Cream Tub"],
    "Baby Products": ["Diapers Pack", "Baby Formula", "Baby Wipes", "Baby Cereal"],
}

PACK_DESCRIPTORS = ["Small Pack", "Family Pack", "Value Pack", "Classic", "Economy", "Premium", "Jumbo", ""]

ORDER_CHANNELS = ["mobile_app", "call_center", "sales_rep_visit", "whatsapp"]
ORDER_CHANNEL_W = [0.55, 0.20, 0.15, 0.10]

PAYMENT_METHODS = ["cash", "card", "mobile_wallet", "bank_transfer"]
PAYMENT_METHOD_W = [0.85, 0.06, 0.06, 0.03]

TIME_PREFS = ["pre_opening", "pre_closing", "mixed", "business_hours"]
TIME_PREF_W = [0.35, 0.32, 0.20, 0.13]

# Segments tuned so that order COUNT (not just value) concentrates hard:
# top 20% of retailers by order count should land around ~70% of all orders.
# That's mostly a function of restocking rhythm (frequency), not basket size.
SEGMENTS = ["mega", "large", "medium", "small", "micro"]
SEGMENT_W = [0.01, 0.06, 0.20, 0.53, 0.20]
SEGMENT_PARAMS = {
    #           rhythm_days=(low,high)  jitter=(low,high)      qty_richness=(low,high)  items=(low,high)
    "mega":   dict(rhythm=(1.0, 2.0),  jitter=(0.15, 0.30), qty_richness=(2.5, 5.0), items=(18, 40)),
    "large":  dict(rhythm=(2.0, 4.0),  jitter=(0.20, 0.40), qty_richness=(1.8, 3.2), items=(10, 24)),
    "medium": dict(rhythm=(7.0, 14.0), jitter=(0.25, 0.55), qty_richness=(1.2, 2.0), items=(5, 14)),
    "small":  dict(rhythm=(30.0, 60.0), jitter=(0.30, 0.70), qty_richness=(0.8, 1.3), items=(2, 8)),
    "micro":  dict(rhythm=(80.0, 180.0), jitter=(0.40, 1.10), qty_richness=(0.5, 0.9), items=(1, 4)),
}

REFUSAL_REASONS = [
    "shop_already_restocked", "shop_closed_on_arrival", "quantity_mismatch",
    "quality_complaint", "price_dispute", "owner_unavailable", "no_reason_given",
]
CANCEL_REASONS = [
    "retailer_changed_mind", "found_cheaper_supplier", "cash_flow_issue",
    "duplicate_order",
]
PAYMENT_FAIL_REASONS = [
    "insufficient_funds", "card_declined", "network_timeout", "wallet_limit_exceeded",
    "expired_card", "otp_failed",
]


# ============================================================================
# HELPERS
# ============================================================================

def choice_w(rng, options, weights, size=None):
    return rng.choice(options, size=size, p=np.asarray(weights) / np.sum(weights))


def clip01(x):
    return min(1.0, max(0.0, x))


def r2(x):
    return round(float(x), 2)


def gen_device_id(rng):
    chars = "0123456789ABCDEF"
    idx = rng.integers(0, len(chars), size=10)
    return "DEV-" + "".join(chars[i] for i in idx)


class JsonlWriter:
    """Streams dicts to a JSONL file, converting numpy scalars along the way."""

    def __init__(self, path):
        self.path = path
        self._f = open(path, "w", encoding="utf-8")
        self.count = 0

    def write(self, rec: dict):
        self._f.write(json.dumps(rec, default=_json_default, ensure_ascii=False))
        self._f.write("\n")
        self.count += 1

    def close(self):
        self._f.close()


def _json_default(o):
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        return round(float(o), 4)
    if isinstance(o, (np.bool_,)):
        return bool(o)
    if isinstance(o, datetime):
        return o.isoformat()
    raise TypeError(f"not serializable: {type(o)}")


# ============================================================================
# DELIVERY AREAS
# ============================================================================

def gen_delivery_areas(rng, n):
    names = [(n_, "Cairo") for n_ in AREA_NAMES_CAIRO] + [(n_, "Giza") for n_ in AREA_NAMES_GIZA]
    rng.shuffle(names)
    names = names[:n]
    areas = []
    for i, (name, city) in enumerate(names):
        zone = choice_w(rng, ZONE_TYPES, [0.30, 0.30, 0.20, 0.15, 0.05])
        base_dist = {"urban_dense": (1, 10), "urban": (4, 16), "suburban": (10, 28),
                     "satellite_city": (20, 45), "informal": (6, 22)}[zone]
        distance_km = r2(rng.uniform(*base_dist))
        congestion = clip01(rng.beta(2.5, 3.0) + (0.15 if zone == "urban_dense" else 0))
        base_refusal_rate = clip01(
            0.03
            + (0.05 if zone == "informal" else 0)
            + (0.02 if zone == "satellite_city" else 0)
            + rng.normal(0, 0.01)
        )
        areas.append(dict(
            area_id=f"AREA-{i+1:03d}",
            name=name,
            city=city,
            zone_type=zone,
            distance_from_hub_km=distance_km,
            traffic_congestion_index=r2(congestion),
            base_refusal_rate=r2(base_refusal_rate),
            avg_delivery_window_hours=r2(rng.uniform(2, 8) + distance_km / 10),
        ))
    return areas


# ============================================================================
# SKUS
# ============================================================================

def gen_skus(rng, n):
    cats = list(SKU_CATEGORIES.keys())
    cat_w = rng.dirichlet(np.ones(len(cats)) * 4)
    skus = []
    for i in range(n):
        cat = rng.choice(cats, p=cat_w)
        lo, hi, perish_p, shelf = SKU_CATEGORIES[cat]
        brand = rng.choice(BRAND_POOL)
        noun = rng.choice(PRODUCT_NOUNS[cat])
        pack = rng.choice(PACK_DESCRIPTORS)
        case_pack_size = int(rng.choice([6, 12, 12, 24, 24, 48], p=[0.15, 0.30, 0.20, 0.20, 0.10, 0.05]))
        case_price = float(np.exp(rng.uniform(math.log(lo), math.log(hi))))
        unit_price = case_price / case_pack_size
        is_perishable = bool(rng.random() < perish_p)
        weight_kg = r2(rng.uniform(0.15, 1.2) * case_pack_size)
        popularity = float(rng.pareto(1.6) + 0.05)
        name = f"{brand} {noun}" + (f" - {pack}" if pack else "")
        skus.append(dict(
            sku_id=f"SKU-{i+1:05d}",
            name=name,
            category=cat,
            brand=brand,
            case_pack_size=case_pack_size,
            unit_price_egp=r2(unit_price),
            case_price_egp=r2(case_price),
            is_perishable=is_perishable,
            shelf_life_days=int(rng.integers(shelf[0], shelf[1] + 1)),
            weight_kg_per_case=weight_kg,
            popularity_weight=r2(popularity),
        ))
    return skus


# ============================================================================
# RETAILERS  (base attributes only -- lifetime stats filled in at the end)
# ============================================================================

def gen_retailers(rng, n, areas, start_date, end_date):
    area_ids = [a["area_id"] for a in areas]
    span_days = (end_date - start_date).days

    retailers = []
    for i in range(n):
        segment = choice_w(rng, SEGMENTS, SEGMENT_W)
        p = SEGMENT_PARAMS[segment]
        shop_type = choice_w(rng, SHOP_TYPES, SHOP_TYPE_W)
        area_id = rng.choice(area_ids)
        owner = rng.choice(FIRST_NAMES)
        shop_word = rng.choice(SHOP_WORDS_BY_TYPE[shop_type])
        name = f"{owner} {shop_word}"

        if rng.random() < 0.75:
            registration_date = start_date - timedelta(days=int(rng.uniform(30, 1500)))
        else:
            registration_date = start_date + timedelta(days=int(rng.uniform(0, span_days)))

        rhythm_days_base = float(rng.uniform(*p["rhythm"]))
        rhythm_jitter = float(rng.uniform(*p["jitter"]))
        qty_richness = float(rng.uniform(*p["qty_richness"]))
        item_count_lo, item_count_hi = p["items"]

        reliability_score = float(rng.beta(6, 2))
        churns = rng.random() < {"mega": 0.02, "large": 0.04, "small": 0.10, "medium": 0.06, "micro": 0.16}[segment]
        churn_offset = float(rng.uniform(0.2, 0.95)) if churns else None

        payment_terms = "credit_eligible" if segment in ("mega", "large") and rng.random() < 0.6 else (
            "cash_and_wallet" if rng.random() < 0.7 else "cash_only"
        )
        credit_limit = 0.0
        if payment_terms == "credit_eligible":
            credit_limit = r2(np.exp(rng.normal(math.log(qty_richness * 8000), 0.4)))

        # ~4.5% of retailers have a genuine track record of cancelling orders
        is_serial_canceller = bool(rng.random() < 0.045)

        time_pref = choice_w(rng, TIME_PREFS, TIME_PREF_W)

        retailers.append(dict(
            retailer_id=f"RET-{i+1:06d}",
            name=name,
            shop_type=shop_type,
            segment=segment,
            area_id=area_id,
            registration_date=registration_date.date().isoformat(),
            payment_terms=payment_terms,
            credit_limit_egp=credit_limit,
            preferred_order_time=time_pref,
            device_id=gen_device_id(rng),
            is_ghost_ring_member=False,
            ghost_ring_id=None,
            is_serial_canceller=is_serial_canceller,
            reliability_score=r2(reliability_score),
            restock_rhythm_days=r2(rhythm_days_base),
            restock_rhythm_jitter=r2(rhythm_jitter),
            # --- internal simulation params, stripped before writing ---
            _qty_richness=qty_richness,
            _item_count_range=(item_count_lo, item_count_hi),
            _churn_offset=churn_offset,
            _registration_dt=registration_date,
        ))
    return retailers


def assign_ghost_rings(rng, retailers, target_members):
    """Groups of 3-8 retailers share one device_id -- ghost/mule accounts
    ordering off the same phone. This is the ONLY field where the pattern
    is visible; nothing else about a ghost order is deliberately anomalous."""
    pool = [r for r in retailers if not r["is_serial_canceller"]]
    rng.shuffle(pool)
    idx = 0
    ring_num = 0
    assigned = 0
    while assigned < target_members and idx + 3 <= len(pool):
        size = int(rng.integers(3, 9))  # 3-8 inclusive
        size = min(size, len(pool) - idx)
        if size < 3:
            break
        ring_num += 1
        shared_device = gen_device_id(rng)
        ring_id = f"RING-{ring_num:04d}"
        for r in pool[idx: idx + size]:
            r["device_id"] = shared_device
            r["is_ghost_ring_member"] = True
            r["ghost_ring_id"] = ring_id
        assigned += size
        idx += size
    return assigned


def calibrate_rhythms(retailers, start_date, end_date, target_orders):
    """Scale each retailer's rhythm so the *expected* order count sums to ~target."""
    expected_total = 0.0
    active_days_map = {}
    for r in retailers:
        join = max(start_date, r["_registration_dt"])
        end = end_date
        if r["_churn_offset"] is not None:
            span = (end_date - join).days
            end = join + timedelta(days=max(1, int(span * r["_churn_offset"])))
        active_days = max(1, (end - join).days)
        active_days_map[r["retailer_id"]] = (join, end, active_days)
        expected_total += active_days / r["restock_rhythm_days"]

    scale = expected_total / target_orders if target_orders else 1.0
    for r in retailers:
        r["restock_rhythm_days"] = r2(r["restock_rhythm_days"] * scale)
        join, end, active_days = active_days_map[r["retailer_id"]]
        r["_join_dt"], r["_end_dt"] = join, end
    return retailers


# ============================================================================
# PHASE A: descriptive order simulation (no completion decision yet)
# ============================================================================

def sample_order_hour(rng, pref):
    if pref == "pre_opening":
        hour = rng.normal(6.0, 1.0)
        hour = min(9.5, max(4.0, hour))
    elif pref == "pre_closing":
        hour = rng.normal(21.5, 1.2)
        hour = min(23.9, max(19.0, hour))
    elif pref == "business_hours":
        hour = rng.uniform(10.0, 18.0)
    else:  # mixed
        hour = rng.normal(6.0, 1.0) if rng.random() < 0.5 else rng.normal(21.5, 1.2)
        hour = min(23.9, max(4.0, hour))
    return hour


def adjust_for_weekend(rng, dt):
    """Egypt weekend ~ Friday (+ light Saturday dampening): push some Friday orders to Saturday."""
    if dt.weekday() == 4 and rng.random() < 0.65:  # Friday
        dt = dt + timedelta(days=1)
    return dt


def simulate_payment(rng, retailer, order_value, order_dt, method):
    """Returns (attempts: list[dict], final_success: bool)."""
    base_success_p = {"card": 0.93, "mobile_wallet": 0.95, "bank_transfer": 0.88}[method]
    success_p = clip01(base_success_p - (1 - retailer["reliability_score"]) * 0.25)
    attempts = []
    max_attempts = 3
    ts = order_dt
    final_success = False
    for k in range(1, max_attempts + 1):
        ts = ts + timedelta(minutes=int(rng.uniform(2, 90)))
        success = rng.random() < success_p
        attempt = dict(
            order_id=None,  # filled by caller
            retailer_id=retailer["retailer_id"],
            method=method,
            amount_egp=r2(order_value),
            attempt_number=k,
            attempted_at=ts.isoformat(timespec="seconds"),
            status="success" if success else "failed",
            failure_reason=None if success else str(rng.choice(PAYMENT_FAIL_REASONS)),
            is_final_attempt=success or k == max_attempts,
        )
        attempts.append(attempt)
        if success:
            final_success = True
            break
        success_p = clip01(success_p * rng.uniform(0.6, 1.0))
    return attempts, final_success


def simulate_orders(rng, retailers, skus, areas, start_date, end_date):
    """Per-retailer point process. Every order is descriptive-only at this
    stage: status is PENDING, order_completed defaults True/failure_type
    None, to be overwritten by assign_outcomes()."""
    sku_ids = np.array([s["sku_id"] for s in skus])
    sku_case_price = np.array([s["case_price_egp"] for s in skus])
    sku_unit_price = np.array([s["unit_price_egp"] for s in skus])
    sku_pop = np.array([s["popularity_weight"] for s in skus], dtype=float)
    sku_probs = sku_pop / sku_pop.sum()
    n_skus = len(skus)

    order_id_ctr = 0
    orders_out = []
    payment_attempts_by_order = {}

    for r in retailers:
        rid = r["retailer_id"]
        join, end = r["_join_dt"], r["_end_dt"]
        if join >= end:
            continue

        rhythm = r["restock_rhythm_days"]
        jitter = r["restock_rhythm_jitter"]
        qty_richness = r["_qty_richness"]
        item_lo, item_hi = r["_item_count_range"]

        orders_placed = 0
        prior_order_dt = None
        # Welford running mean/std of order value, computed on orders BEFORE current
        wf_n, wf_mean, wf_m2 = 0, 0.0, 0.0

        cur_dt = join + timedelta(hours=float(rng.uniform(0, 20)))

        while True:
            shape = 1.0 / max(jitter, 0.05) ** 2
            scale = rhythm / shape
            gap = float(rng.gamma(shape, scale))
            gap = max(0.4, gap)
            cur_dt = cur_dt + timedelta(days=gap)
            if cur_dt > end:
                break

            hour = sample_order_hour(rng, r["preferred_order_time"])
            order_dt = datetime(cur_dt.year, cur_dt.month, cur_dt.day) + timedelta(hours=hour)
            order_dt = adjust_for_weekend(rng, order_dt)
            # re-sampling the hour independently each time can -- rarely, when
            # the gap is small -- land before the previous order. Clamp so
            # timestamps (and gaps) stay strictly increasing.
            if prior_order_dt is not None and order_dt <= prior_order_dt:
                order_dt = prior_order_dt + timedelta(hours=float(rng.uniform(0.5, 4.0)))
            cur_dt = order_dt
            if order_dt > end:
                break

            orders_placed += 1
            order_id_ctr += 1
            order_id = f"ORD-{order_id_ctr:07d}"

            gap_days = None
            if prior_order_dt is not None:
                gap_days = (order_dt - prior_order_dt).total_seconds() / 86400.0

            # --- basket: integer case quantities x catalogue case price, no
            #     rescaling afterwards -- this is what keeps line_total_egp
            #     exactly qty_cases*case_price_egp and order_value_egp
            #     exactly the sum of line totals.
            n_items = int(np.clip(rng.poisson((item_lo + item_hi) / 2), 1, item_hi * 2))
            chosen = rng.choice(n_skus, size=min(n_items, n_skus), replace=True, p=sku_probs)
            uniq, counts = np.unique(chosen, return_counts=True)

            qty_hi = max(1, int(round(3 * qty_richness)))
            if rng.random() < 0.02:  # occasional big restock before a holiday etc.
                qty_hi = int(qty_hi * rng.integers(2, 6))
            qty_mult = rng.integers(1, qty_hi + 1, size=len(uniq))
            line_qty = counts * qty_mult
            line_case_price = sku_case_price[uniq]
            unit_price_final = sku_unit_price[uniq]

            items = []
            for j in range(len(uniq)):
                qty = int(line_qty[j])
                case_price = float(line_case_price[j])
                items.append(dict(
                    sku_id=str(sku_ids[uniq[j]]),
                    qty_cases=qty,
                    unit_price_egp=r2(float(unit_price_final[j])),
                    case_price_egp=r2(case_price),
                    line_total_egp=r2(qty * case_price),
                ))
            order_value = r2(sum(it["line_total_egp"] for it in items))

            if wf_n >= 2:
                std = math.sqrt(max(wf_m2 / wf_n, 1e-6))
                value_zscore = (order_value - wf_mean) / max(std, 1.0)
            else:
                value_zscore = 0.0
            is_new_retailer = orders_placed <= 3

            method = choice_w(rng, PAYMENT_METHODS, PAYMENT_METHOD_W)
            if method != "cash":
                attempts, _ = simulate_payment(rng, r, order_value, order_dt, method)
                for a in attempts:
                    a["order_id"] = order_id
                payment_attempts_by_order[order_id] = attempts

            if wf_n == 0:
                wf_mean, wf_m2 = order_value, 0.0
                wf_n = 1
            else:
                wf_n += 1
                delta = order_value - wf_mean
                wf_mean += delta / wf_n
                wf_m2 += delta * (order_value - wf_mean)

            prior_order_dt = order_dt

            orders_out.append(dict(
                order_id=order_id,
                retailer_id=rid,
                device_id=r["device_id"],
                area_id=r["area_id"],
                retailer_home_area_id=r["area_id"],
                order_datetime=order_dt.isoformat(timespec="seconds"),
                order_channel=str(choice_w(rng, ORDER_CHANNELS, ORDER_CHANNEL_W)),
                payment_method=method,
                items=items,
                n_items=len(items),
                order_value_egp=order_value,
                gap_days_since_prior_order=r2(gap_days) if gap_days is not None else None,
                retailer_orders_to_date=orders_placed,
                value_zscore_vs_retailer_history=r2(value_zscore),
                is_new_retailer=is_new_retailer,
                status="PENDING",
                order_completed=True,
                failure_type=None,
                failure_reason=None,
            ))

    return orders_out, payment_attempts_by_order


# ============================================================================
# PHASE B/C: global outcome assignment (the hidden ground truth)
# ============================================================================

def assign_outcomes(rng, orders, retailers, areas):
    """Selects which orders fail and why, in a fixed priority order so no
    order is claimed twice. Each category's candidate pool IS its fingerprint
    -- e.g. GHOST_ACCOUNT only ever draws from retailers pre-assigned to a
    shared device_id, BULK_ANOMALY only draws from genuine value_zscore
    outliers, PAYMENT_CASCADE only draws from non-cash orders (and forces a
    real all-failed payment history onto the ones it picks)."""
    retailers_by_id = {r["retailer_id"]: r for r in retailers}
    areas_by_id = {a["area_id"]: a for a in areas}
    area_ids = [a["area_id"] for a in areas]

    n = len(orders)
    target_failed = round(n * FAILURE_RATE)
    type_targets = {}
    running = 0
    for t in ["GHOST_ACCOUNT", "SERIAL_CANCEL", "ADDRESS_ANOMALY", "PAYMENT_CASCADE", "BULK_ANOMALY"]:
        c = round(target_failed * FAILURE_TYPE_SHARE[t])
        type_targets[t] = c
        running += c
    type_targets["REFUSAL"] = target_failed - running

    orders_by_retailer = defaultdict(list)
    for o in orders:
        orders_by_retailer[o["retailer_id"]].append(o)
    for lst in orders_by_retailer.values():
        lst.sort(key=lambda o: o["order_datetime"])

    used = set()
    actual = {}

    # ---- GHOST_ACCOUNT: the retailer's first order, from ring members only ----
    ghost_candidates = []
    for rid, ros in orders_by_retailer.items():
        if retailers_by_id[rid]["is_ghost_ring_member"] and ros:
            ghost_candidates.append(ros[0])
    rng.shuffle(ghost_candidates)
    chosen = ghost_candidates[: type_targets["GHOST_ACCOUNT"]]
    for o in chosen:
        o["order_completed"] = False
        o["failure_type"] = "GHOST_ACCOUNT"
        o["failure_reason"] = None
        used.add(o["order_id"])
    actual["GHOST_ACCOUNT"] = len(chosen)

    # ---- PAYMENT_CASCADE: non-cash orders, forced all-failed payment history ----
    noncash = [o for o in orders if o["order_id"] not in used and o["payment_method"] != "cash"]
    rng.shuffle(noncash)
    chosen = noncash[: type_targets["PAYMENT_CASCADE"]]
    forced_payment_attempts = {}
    for o in chosen:
        ts = datetime.fromisoformat(o["order_datetime"])
        attempts = []
        last_reason = None
        for k in range(1, 4):
            ts = ts + timedelta(minutes=int(rng.uniform(2, 90)))
            last_reason = str(rng.choice(PAYMENT_FAIL_REASONS))
            attempts.append(dict(
                order_id=o["order_id"], retailer_id=o["retailer_id"], method=o["payment_method"],
                amount_egp=o["order_value_egp"], attempt_number=k,
                attempted_at=ts.isoformat(timespec="seconds"),
                status="failed", failure_reason=last_reason,
                is_final_attempt=(k == 3),
            ))
        forced_payment_attempts[o["order_id"]] = attempts
        o["order_completed"] = False
        o["failure_type"] = "PAYMENT_CASCADE"
        o["failure_reason"] = last_reason
        used.add(o["order_id"])
    actual["PAYMENT_CASCADE"] = len(chosen)

    # ---- SERIAL_CANCEL: several orders from the SAME retailer, only from
    #      retailers with a genuine track record (is_serial_canceller) ----
    serial_ids = [rid for rid, r in retailers_by_id.items() if r["is_serial_canceller"]]
    rng.shuffle(serial_ids)
    groups = []
    for rid in serial_ids:
        ros = [o for o in orders_by_retailer.get(rid, []) if o["order_id"] not in used]
        if len(ros) < 2:
            continue
        k = max(2, int(len(ros) * rng.uniform(0.3, 0.6)))
        k = min(k, len(ros))
        idx = rng.choice(len(ros), size=k, replace=False)
        groups.append([ros[i] for i in idx])
    selected = []
    target = type_targets["SERIAL_CANCEL"]
    for group in groups:
        if len(selected) >= target:
            break
        selected.extend(group)
    for o in selected:
        o["order_completed"] = False
        o["failure_type"] = "SERIAL_CANCEL"
        o["failure_reason"] = str(rng.choice(CANCEL_REASONS))
        used.add(o["order_id"])
    actual["SERIAL_CANCEL"] = len(selected)

    # ---- BULK_ANOMALY: genuine top value_zscore outliers, not manufactured ----
    remaining = [o for o in orders if o["order_id"] not in used]
    remaining.sort(key=lambda o: o["value_zscore_vs_retailer_history"], reverse=True)
    chosen = remaining[: type_targets["BULK_ANOMALY"]]
    for o in chosen:
        o["order_completed"] = False
        o["failure_type"] = "BULK_ANOMALY"
        o["failure_reason"] = "order_value_outlier"
        used.add(o["order_id"])
    actual["BULK_ANOMALY"] = len(chosen)

    # ---- ADDRESS_ANOMALY: delivery area overridden to NOT match retailer's home area ----
    remaining = [o for o in orders if o["order_id"] not in used]
    rng.shuffle(remaining)
    chosen = remaining[: type_targets["ADDRESS_ANOMALY"]]
    for o in chosen:
        other_areas = [a for a in area_ids if a != o["retailer_home_area_id"]]
        o["area_id"] = str(rng.choice(other_areas))
        o["order_completed"] = False
        o["failure_type"] = "ADDRESS_ANOMALY"
        o["failure_reason"] = "delivery_address_mismatch"
        used.add(o["order_id"])
    actual["ADDRESS_ANOMALY"] = len(chosen)

    # ---- REFUSAL: catch-all, weighted toward genuine risk factors. Also
    #      absorbs any shortfall from the categories above (each category's
    #      own actual vs. its own target) so the overall ~8% failure rate
    #      holds even if a candidate pool ran dry. ----
    deficit = sum(type_targets[t] - actual[t] for t in
                  ["GHOST_ACCOUNT", "SERIAL_CANCEL", "ADDRESS_ANOMALY", "PAYMENT_CASCADE", "BULK_ANOMALY"])
    refusal_target = max(0, type_targets["REFUSAL"] + deficit)
    remaining = [o for o in orders if o["order_id"] not in used]
    refusal_target = min(refusal_target, len(remaining))
    weights = np.empty(len(remaining))
    for i, o in enumerate(remaining):
        r = retailers_by_id[o["retailer_id"]]
        darea = areas_by_id[o["area_id"]]
        w = (1.5 - r["reliability_score"]) * (1.0 + darea["base_refusal_rate"] * 4)
        w += 0.4 if o["payment_method"] == "cash" else 0.0
        weights[i] = max(w, 0.01)
    weights = weights / weights.sum()
    idx = rng.choice(len(remaining), size=refusal_target, replace=False, p=weights)
    for i in idx:
        o = remaining[i]
        o["order_completed"] = False
        o["failure_type"] = "REFUSAL"
        o["failure_reason"] = str(rng.choice(REFUSAL_REASONS))
        used.add(o["order_id"])
    actual["REFUSAL"] = len(idx)

    return type_targets, actual, forced_payment_attempts


# ============================================================================
# PHASE D: retailer aggregates, computed straight from the final orders
# ============================================================================

def finalize_retailer_aggregates(retailers, orders):
    orders_by_retailer = defaultdict(list)
    for o in orders:
        orders_by_retailer[o["retailer_id"]].append(o)
    for lst in orders_by_retailer.values():
        lst.sort(key=lambda o: o["order_datetime"])

    for r in retailers:
        ros = orders_by_retailer.get(r["retailer_id"], [])
        total = len(ros)
        completed = [o for o in ros if o["order_completed"]]
        failed = [o for o in ros if not o["order_completed"]]
        failure_type_counts = {ft: 0 for ft in FAILURE_TYPES}
        for o in failed:
            failure_type_counts[o["failure_type"]] += 1
        gaps = [o["gap_days_since_prior_order"] for o in ros if o["gap_days_since_prior_order"] is not None]

        r["first_order_date"] = ros[0]["order_datetime"] if ros else None
        r["last_order_date"] = ros[-1]["order_datetime"] if ros else None
        r["total_orders_placed"] = total
        r["orders_completed"] = len(completed)
        r["orders_failed"] = len(failed)
        r["failure_type_counts"] = failure_type_counts
        r["lifetime_value_egp"] = r2(sum(o["order_value_egp"] for o in completed))
        r["avg_order_value_egp"] = r2(sum(o["order_value_egp"] for o in ros) / total) if total else None
        r["avg_order_gap_days"] = r2(statistics.mean(gaps)) if gaps else None
        r["order_gap_std_days"] = r2(statistics.pstdev(gaps)) if len(gaps) > 1 else None
        r["completion_rate"] = r2(len(completed) / total) if total else None


def clean_retailer_record(r):
    return {k: v for k, v in r.items() if not k.startswith("_")}


# ============================================================================
# MAIN
# ============================================================================

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--retailers", type=int, default=DEFAULTS["n_retailers"])
    ap.add_argument("--skus", type=int, default=DEFAULTS["n_skus"])
    ap.add_argument("--areas", type=int, default=DEFAULTS["n_areas"])
    ap.add_argument("--orders", type=int, default=DEFAULTS["n_orders_target"])
    ap.add_argument("--seed", type=int, default=DEFAULTS["seed"])
    ap.add_argument("--start-date", type=str, default=DEFAULTS["start_date"])
    ap.add_argument("--months", type=int, default=DEFAULTS["months"])
    ap.add_argument("--out-dir", type=str, default=DEFAULTS["out_dir"])
    args = ap.parse_args()

    rng = np.random.default_rng(args.seed)

    start_date = datetime.fromisoformat(args.start_date)
    end_date = start_date + timedelta(days=30.44 * args.months)

    os.makedirs(args.out_dir, exist_ok=True)

    print(f"[1/6] Generating {args.areas} delivery areas...")
    areas = gen_delivery_areas(rng, args.areas)

    print(f"[2/6] Generating {args.skus} SKUs...")
    skus = gen_skus(rng, args.skus)

    print(f"[3/6] Generating {args.retailers} retailers (base attributes)...")
    retailers = gen_retailers(rng, args.retailers, areas, start_date, end_date)
    # Calibrate rhythms against an inflated target: the stochastic point
    # process + window-boundary losses reliably undershoot the analytic
    # expectation by ~5-10%, so aim high enough to clear the real floor.
    calibration_target = int(args.orders * 1.12)
    retailers = calibrate_rhythms(retailers, start_date, end_date, calibration_target)
    n_ghost_members = round(args.orders * FAILURE_RATE * FAILURE_TYPE_SHARE["GHOST_ACCOUNT"] * 1.3)
    assigned = assign_ghost_rings(rng, retailers, n_ghost_members)
    print(f"      -> {assigned} retailers assigned into device-sharing ghost rings")

    print("[4/6] Simulating orders (descriptive fields only)...")
    orders, payment_attempts_by_order = simulate_orders(rng, retailers, skus, areas, start_date, end_date)
    print(f"      -> generated {len(orders)} orders")

    print("[5/6] Assigning hidden ground-truth outcomes...")
    type_targets, actual, forced_payment_attempts = assign_outcomes(rng, orders, retailers, areas)
    payment_attempts_by_order.update(forced_payment_attempts)
    for ft in FAILURE_TYPES:
        print(f"      -> {ft}: target={type_targets[ft]} actual={actual[ft]}")

    finalize_retailer_aggregates(retailers, orders)

    print("[6/6] Writing JSONL files...")
    w = JsonlWriter(os.path.join(args.out_dir, "delivery_areas.jsonl"))
    for a in areas:
        w.write(a)
    w.close()

    w = JsonlWriter(os.path.join(args.out_dir, "skus.jsonl"))
    for s in skus:
        w.write(s)
    w.close()

    w = JsonlWriter(os.path.join(args.out_dir, "retailers.jsonl"))
    for r in retailers:
        w.write(clean_retailer_record(r))
    w.close()

    orders.sort(key=lambda o: o["order_datetime"])
    w = JsonlWriter(os.path.join(args.out_dir, "orders.jsonl"))
    for o in orders:
        w.write(o)
    w.close()

    payment_attempts = []
    for order_id, attempts in payment_attempts_by_order.items():
        payment_attempts.extend(attempts)
    payment_attempts.sort(key=lambda p: p["attempted_at"])
    w = JsonlWriter(os.path.join(args.out_dir, "payment_attempts.jsonl"))
    for p in payment_attempts:
        w.write(p)
    w.close()

    n_failed = sum(1 for o in orders if not o["order_completed"])
    print("Done.")
    print(f"  areas:             {len(areas)}")
    print(f"  skus:              {len(skus)}")
    print(f"  retailers:         {len(retailers)}")
    print(f"  orders:            {len(orders)}  (failed: {n_failed}, {n_failed/len(orders):.2%})")
    print(f"  payment_attempts:  {len(payment_attempts)}")


if __name__ == "__main__":
    main()
