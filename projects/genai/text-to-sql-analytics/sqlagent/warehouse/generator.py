# Author: Animesh Kumar Dubey

"""Deterministic generator for the synthetic retail warehouse.

A seeded ``random.Random`` drives everything, so the same seed and scale always give
byte-identical tables (and the same ``data_version``, a SHA-256 over their CSV form).
At scale 1.0 there are about 25 000 orders and 50 000 order lines over 2024 and 2025,
with seasonality (November and December peaks), weekend uplift, growth from 2024 to
2025, promotions, cancellations and returns. Every name is invented.

Money is generated in integer cents and written as fixed two-decimal strings, so the
generated values are exact and identical on every platform.
"""

from __future__ import annotations

import csv
import hashlib
import io
import random
from dataclasses import dataclass, field
from datetime import date, timedelta

from .schema import TABLES

START = date(2024, 1, 1)
END = date(2025, 12, 31)
REGIONS = ("North", "South", "East", "West")
CITIES = {
    "North": ("Ashford", "Brookvale", "Cedar Falls", "Dunmore", "Elmwood", "Fairhaven"),
    "South": ("Granite Bay", "Harbor Point", "Ironwood", "Juniper Springs", "Kingsport", "Lakeside"),
    "East": ("Marston", "Newbury", "Oakridge", "Pinecrest", "Queensbridge", "Riverton"),
    "West": ("Silverlake", "Thornbury", "Upland", "Valemont", "Westbrook", "Yarrow Glen"),
}
STORE_FORMATS = ("flagship", "standard", "standard", "standard", "outlet", "outlet")
CATALOG = {
    # category: (subcategories, brands, price range in dollars, popularity, return probability)
    "Electronics": (
        ("Audio", "Computers", "Phones", "Smart Home", "Cameras"),
        ("Voltra", "Nexwave", "Lumio"),
        (40, 900),
        1.4,
        0.06,
    ),
    "Home & Kitchen": (
        ("Cookware", "Furniture", "Bedding", "Appliances"),
        ("Hearthly", "Casa Norte", "Oakline"),
        (15, 450),
        1.2,
        0.04,
    ),
    "Apparel": (
        ("Menswear", "Womenswear", "Footwear", "Accessories"),
        ("Threadline", "Northloom", "Vela"),
        (12, 160),
        1.5,
        0.12,
    ),
    "Sports & Outdoors": (("Fitness", "Camping", "Cycling"), ("Peakform", "Trailbound"), (20, 600), 0.9, 0.05),
    "Beauty": (("Skincare", "Fragrance", "Haircare"), ("Glowen", "Purelle"), (8, 120), 1.0, 0.03),
    "Toys": (("Board Games", "Building Sets", "Outdoor Play"), ("Brickly", "Playfold"), (10, 140), 0.8, 0.04),
    "Grocery": (("Snacks", "Beverages", "Pantry"), ("Harvest Lane", "Crisp & Co"), (2, 25), 1.6, 0.01),
    "Books": (("Fiction", "Non-fiction", "Children"), ("Inkwell Press", "Paperleaf"), (6, 45), 0.7, 0.02),
}
FIRST_NAMES = (
    "Avery",
    "Blake",
    "Casey",
    "Dakota",
    "Emerson",
    "Finley",
    "Gray",
    "Harper",
    "Indigo",
    "Jordan",
    "Kai",
    "Logan",
    "Morgan",
    "Noel",
    "Oakley",
    "Parker",
    "Quinn",
    "Reese",
    "Sage",
    "Taylor",
    "Umi",
    "Val",
    "Wren",
    "Yael",
    "Zion",
    "Ari",
    "Bellamy",
    "Cruz",
    "Drew",
    "Ellis",
)
LAST_NAMES = (
    "Abbott",
    "Barlow",
    "Calloway",
    "Delgado",
    "Ellison",
    "Fairchild",
    "Garrick",
    "Holloway",
    "Iverson",
    "Jarvis",
    "Kessler",
    "Lindqvist",
    "Marlowe",
    "Nakamura",
    "Okafor",
    "Pemberton",
    "Quintero",
    "Rasmussen",
    "Sorensen",
    "Thackeray",
    "Underhill",
    "Vasquez",
    "Whitaker",
    "Yardley",
    "Zielinski",
    "Ashby",
    "Brennan",
    "Castellanos",
)
SEGMENTS = (("value", 0.45), ("mainstream", 0.4), ("premium", 0.15))
TIERS = (("none", 0.5), ("silver", 0.28), ("gold", 0.16), ("platinum", 0.06))
CHANNELS = (("store", 0.55), ("online", 0.35), ("mobile", 0.10))
PAYMENTS = (("card", 0.62), ("wallet", 0.2), ("cash", 0.12), ("gift_card", 0.06))
RETURN_REASONS = ("damaged", "wrong_size", "not_as_described", "changed_mind", "late_delivery")
SEASONALITY = {
    1: 0.75,
    2: 0.8,
    3: 0.9,
    4: 0.92,
    5: 0.97,
    6: 0.95,
    7: 0.98,
    8: 1.05,
    9: 0.93,
    10: 1.0,
    11: 1.45,
    12: 1.7,
}
PROMOTION_PLAN = (
    # name, month, day, length in days, type, discount %, channel
    ("New Year Clearance", 1, 2, 14, "clearance", 30, "all"),
    ("Valentine Gifts", 2, 5, 10, "percent_off", 15, "all"),
    ("Spring Refresh", 3, 15, 14, "percent_off", 20, "all"),
    ("Easter Weekend", 4, 10, 5, "percent_off", 10, "store"),
    ("Summer Kickoff", 6, 1, 14, "percent_off", 15, "all"),
    ("Mid-Year App Deals", 7, 10, 7, "percent_off", 25, "mobile"),
    ("Back to School", 8, 10, 21, "percent_off", 15, "all"),
    ("Autumn Online Week", 10, 7, 7, "percent_off", 20, "online"),
    ("Black Friday", 11, 24, 6, "percent_off", 35, "all"),
    ("Cyber Monday", 11, 30, 3, "percent_off", 30, "online"),
    ("Holiday Countdown", 12, 8, 12, "percent_off", 20, "all"),
    ("Boxing Week", 12, 26, 6, "clearance", 40, "store"),
    ("Loyalty Days", 9, 12, 4, "bogo", 25, "all"),
    ("Spring Toys", 4, 20, 10, "percent_off", 20, "all"),
    ("Grill Season", 5, 18, 9, "percent_off", 15, "store"),
)


def fiscal_parts(d: date) -> tuple[int, int, int]:
    """The fiscal year starts on February 1 and is named after the calendar year it starts in."""
    fiscal_year = d.year if d.month >= 2 else d.year - 1
    fiscal_month = (d.month - 2) % 12 + 1
    return fiscal_year, (fiscal_month - 1) // 3 + 1, fiscal_month


def _pick(rng: random.Random, weighted: tuple[tuple[str, float], ...]) -> str:
    return rng.choices([v for v, _ in weighted], weights=[w for _, w in weighted], k=1)[0]


def _money(cents: int) -> str:
    sign = "-" if cents < 0 else ""
    cents = abs(cents)
    return f"{sign}{cents // 100}.{cents % 100:02d}"


@dataclass
class Warehouse:
    seed: int
    scale: float
    rows: dict[str, list[tuple]] = field(default_factory=dict)

    def csv_text(self, table: str) -> str:
        buf = io.StringIO()
        writer = csv.writer(buf, lineterminator="\n")
        spec = next(t for t in TABLES if t.name == table)
        writer.writerow(spec.column_names)
        for row in self.rows[table]:
            writer.writerow(["" if v is None else (v.isoformat() if isinstance(v, date) else v) for v in row])
        return buf.getvalue()

    @property
    def data_version(self) -> str:
        digest = hashlib.sha256()
        for spec in TABLES:
            digest.update(spec.name.encode())
            digest.update(self.csv_text(spec.name).encode())
        return digest.hexdigest()[:16]

    def counts(self) -> dict[str, int]:
        return {name: len(rows) for name, rows in self.rows.items()}


def generate(seed: int = 7, scale: float = 1.0) -> Warehouse:
    if scale <= 0:
        raise ValueError("scale must be positive")
    rng = random.Random(seed)
    wh = Warehouse(seed=seed, scale=scale)

    # calendar
    calendar = []
    d = START
    while d <= END:
        fy, fq, fm = fiscal_parts(d)
        calendar.append(
            (
                d,
                d.year,
                (d.month - 1) // 3 + 1,
                d.month,
                d.strftime("%B"),
                d.isocalendar().week,
                d.isoweekday(),
                d.strftime("%A"),
                d.isoweekday() >= 6,
                fy,
                fq,
                fm,
            )
        )
        d += timedelta(days=1)
    wh.rows["calendar"] = calendar

    # stores: six per region, one flagship
    stores = []
    store_ids_by_region: dict[str, list[int]] = {}
    flagship: dict[str, int] = {}
    sid = 0
    for region in REGIONS:
        for city, fmt in zip(CITIES[region], STORE_FORMATS, strict=True):
            sid += 1
            opened = date(2012 + rng.randrange(0, 11), rng.randrange(1, 13), rng.randrange(1, 28))
            size = {"flagship": 60000, "standard": 30000, "outlet": 18000}[fmt] + rng.randrange(-4000, 4000, 500)
            stores.append((sid, f"{city} {fmt.capitalize()}", city, region, fmt, opened, size))
            store_ids_by_region.setdefault(region, []).append(sid)
            if fmt == "flagship":
                flagship[region] = sid
    wh.rows["stores"] = stores

    # products
    products = []
    product_meta = []  # (id, price cents, category, popularity, return probability)
    pid = 0
    for category, (subs, brands, (lo, hi), popularity, ret_p) in CATALOG.items():
        for sub in subs:
            for n in range(1, 11):
                pid += 1
                brand = brands[(n + len(sub)) % len(brands)]
                price = rng.randrange(lo * 100, hi * 100 + 1, 50) + 99 - 100  # prices end in .49 or .99
                price = max(price, 199)
                margin = rng.uniform(0.25, 0.55)
                cost = int(price * (1 - margin))
                launch = date(2020 + rng.randrange(0, 5), rng.randrange(1, 13), rng.randrange(1, 28))
                products.append(
                    (
                        pid,
                        f"{brand} {sub} {chr(64 + n)}{rng.randrange(10, 99)}",
                        category,
                        sub,
                        brand,
                        _money(price),
                        _money(cost),
                        launch,
                    )
                )
                product_meta.append((pid, price, category, popularity * rng.uniform(0.4, 1.6), ret_p))
    wh.rows["products"] = products
    product_weights = [m[3] for m in product_meta]

    # promotions
    promotions = []
    prid = 0
    for year in (2024, 2025):
        for name, month, day, length, kind, pct, channel in PROMOTION_PLAN:
            prid += 1
            start = date(year, month, day)
            promotions.append(
                (prid, f"{name} {year}", kind, _money(pct * 100), channel, start, start + timedelta(days=length - 1))
            )
    wh.rows["promotions"] = promotions

    # customers: home region, segment, loyalty tier; a skewed activity weight makes repeat buyers
    n_customers = max(300, int(3000 * scale))
    customers = []
    customer_meta = []  # (id, region, activity weight, signup date)
    for cid in range(1, n_customers + 1):
        region = REGIONS[rng.randrange(len(REGIONS))]
        city = rng.choice(CITIES[region])
        segment = _pick(rng, SEGMENTS)
        tier = _pick(rng, TIERS)
        signup = (
            START - timedelta(days=rng.randrange(0, 1500))
            if rng.random() < 0.6
            else (START + timedelta(days=rng.randrange(0, (END - START).days - 30)))
        )
        customers.append((cid, rng.choice(FIRST_NAMES), rng.choice(LAST_NAMES), city, region, segment, tier, signup))
        weight = rng.paretovariate(1.6) * {"none": 1.0, "silver": 1.4, "gold": 1.9, "platinum": 2.6}[tier]
        customer_meta.append((cid, region, weight, signup))
    wh.rows["customers"] = customers

    # orders, order items and returns
    orders, items, returns = [], [], []
    oid = iid = rid = 0
    base_per_day = 32.0 * scale
    for day in calendar:
        d = day[0]
        growth = 1.0 if d.year == 2024 else 1.12
        weekend = 1.25 if d.isoweekday() >= 6 else 1.0
        expected = base_per_day * SEASONALITY[d.month] * growth * weekend
        n_orders = int(expected) + (1 if rng.random() < expected - int(expected) else 0)
        eligible = [m for m in customer_meta if m[3] <= d]
        if not eligible or n_orders == 0:
            continue
        chosen = rng.choices(eligible, weights=[m[2] for m in eligible], k=n_orders)
        active_promos = [p for p in promotions if p[5] <= d <= p[6]]
        for cid, region, _, _ in chosen:
            oid += 1
            channel = _pick(rng, CHANNELS)
            order_region = region if rng.random() < 0.85 else REGIONS[rng.randrange(len(REGIONS))]
            store = flagship[order_region] if channel != "store" else rng.choice(store_ids_by_region[order_region])
            status = "cancelled" if rng.random() < 0.05 else "completed"
            promo = None
            usable = [p for p in active_promos if p[4] in ("all", channel)]
            if usable and rng.random() < 0.45:
                promo = rng.choice(usable)
            orders.append((oid, cid, store, d, channel, _pick(rng, PAYMENTS), status, promo[0] if promo else None))
            n_lines = rng.choices((1, 2, 3, 4), weights=(0.42, 0.33, 0.17, 0.08), k=1)[0]
            picked = set()
            for _ in range(n_lines):
                meta = rng.choices(product_meta, weights=product_weights, k=1)[0]
                if meta[0] in picked:
                    continue
                picked.add(meta[0])
                iid += 1
                qty = rng.choices((1, 2, 3, 4, 6), weights=(0.6, 0.22, 0.1, 0.05, 0.03), k=1)[0]
                if meta[2] != "Grocery" and qty > 3:
                    qty = 1
                price = meta[1] if d.year == 2024 else round(meta[1] * 1.03)
                discount = 0
                if promo is not None:
                    discount = round(qty * price * float(promo[3]) / 100)
                items.append((iid, oid, meta[0], qty, _money(price), _money(discount)))
                if status == "completed" and rng.random() < meta[4]:
                    back = d + timedelta(days=rng.randrange(2, 31))
                    if back <= END:
                        rid += 1
                        qty_back = rng.randint(1, qty)
                        refund = qty_back * price - round(discount * qty_back / qty)
                        returns.append((rid, iid, back, qty_back, _money(refund), rng.choice(RETURN_REASONS)))
    wh.rows["orders"] = orders
    wh.rows["order_items"] = items
    wh.rows["returns"] = returns
    return wh
