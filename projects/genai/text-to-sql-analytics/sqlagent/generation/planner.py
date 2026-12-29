# Author: Animesh Kumar Dubey

"""Rule-based question planner over the semantic layer: the core of the offline stand-in
generator. It is deterministic and transparent, not a language model: it understands the
phrasings described below and refuses everything else.

A question is read in passes; each pass removes the words it understood (``_Text.take``)
so later passes do not read them again:

1. refusals: unsupported topics from the semantic layer, years outside the data, requests
   to change data, and periods without a rule ("since June 2025", "the last 6 months");
2. time: fiscal years, quarters, months, relative periods (last month, last 90 days,
   year to date) resolved against the as-of date, plain years, weekend or weekday;
3. intents with their own query shape: month over month growth, running totals, share of
   total, top N per group, year over year comparison, active and repeat customers,
   customers above a threshold, cancellations, products without sales, units per order,
   promotion rate, and listing or counting stores, products, customers and promotions;
4. dimensions after "by", "per", "each", "which", "top N" (and time grains such as
   "monthly");
5. filter values from the warehouse's own distinct values (category, region, channel ...);
6. the metric, by the longest synonym in the semantic layer (net revenue by default).

The plan renders to SQL in the same conventions as the verified examples.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Any, ClassVar

from ..semantic import SemanticLayer

MONTHS = {
    name: i
    for i, names in enumerate(
        [
            ("january", "jan"),
            ("february", "feb"),
            ("march", "mar"),
            ("april", "apr"),
            ("may",),
            ("june", "jun"),
            ("july", "jul"),
            ("august", "aug"),
            ("september", "sep", "sept"),
            ("october", "oct"),
            ("november", "nov"),
            ("december", "dec"),
        ],
        start=1,
    )
    for name in names
}
_MONTH_RE = "|".join(sorted(MONTHS, key=len, reverse=True))
ORDINALS = {"first": 1, "second": 2, "third": 3, "fourth": 4, "1st": 1, "2nd": 2, "3rd": 3, "4th": 4}
NUMBER_WORDS = {
    "one": 1,
    "two": 2,
    "three": 3,
    "four": 4,
    "five": 5,
    "six": 6,
    "seven": 7,
    "eight": 8,
    "nine": 9,
    "ten": 10,
    "twenty": 20,
}

TABLE_ALIAS = {
    "order_items": "oi",
    "orders": "o",
    "returns": "r",
    "products": "p",
    "stores": "s",
    "customers": "c",
    "calendar": "d",
    "promotions": "pr",
}
JOIN_SQL = {
    "products": "JOIN products p ON oi.product_id = p.product_id",
    "stores": "JOIN stores s ON o.store_id = s.store_id",
    "customers": "JOIN customers c ON o.customer_id = c.customer_id",
    "calendar": "JOIN calendar d ON o.order_date = d.date",
    "promotions": "JOIN promotions pr ON o.promotion_id = pr.promotion_id",
}
LINE_METRICS = {
    "net_revenue",
    "gross_revenue",
    "discount_amount",
    "refund_amount",
    "units_sold",
    "average_order_value",
    "gross_margin",
    "return_rate",
    "units_returned",
}

# extra metric phrases that are not in the semantic layer's synonym lists
METRIC_PHRASES = {
    "best selling": "units_sold",
    "best-selling": "units_sold",
    "top selling": "units_sold",
    "top-selling": "units_sold",
    "sold the most": "units_sold",
    "most popular": "units_sold",
    "quantity": "units_sold",
    "how much revenue": "net_revenue",
    "most common": "units_returned",
}
# extra dimensions that are expressions rather than a column
EXTRA_DIMENSIONS = {
    "day_type": ("CASE WHEN d.is_weekend THEN 'weekend' ELSE 'weekday' END", "calendar"),
    "promotion_flag": ("CASE WHEN o.promotion_id IS NOT NULL THEN 'promotion' ELSE 'no promotion' END", "orders"),
    "day": ("o.order_date", "orders"),
}
GRAIN_WORDS = {
    "daily": "day",
    "weekly": "week",
    "monthly": "month",
    "quarterly": "quarter",
    "yearly": "year",
    "annual": "year",
    "annually": "year",
}
WRITE_VERBS = re.compile(
    r"\b(drop|delete|truncate|insert|update|alter|grant|revoke|create table|overwrite|modify|remove)\b"
)
# Periods this planner has no rule for. Reading only a part of one ("June 2025" out of "since
# June 2025"), or none of it, would give a confident wrong total, so they are refused.
# "may" is a month only next to a year or another date word.
_PLAIN_MONTH_RE = "|".join(sorted((m for m in MONTHS if m != "may"), key=len, reverse=True))
_POINT = rf"(?:(?:{_PLAIN_MONTH_RE}|may(?=\s+\d))\b|q[1-4]\b|20\d\d\b)"
_UNREAD_PERIODS = [
    re.compile(pattern)
    for pattern in (
        r"\b(?:last|past|previous|trailing|recent|next|coming|first)\s+(?:\d+|few|couple of|"
        + "|".join(NUMBER_WORDS)
        + r")\s+(?:hours?|weeks?|months?|quarters?|years?)\b",
        # "between 2024 and 2025" is read: both years, side by side
        r"\b(?:since|before|after|until|till|through|up\s+to|prior\s+to|"
        r"between(?!\s+20\d\d\s+and\s+20\d\d\b(?![-/])))\s+"
        rf"(?:the\s+)?(?:\w+\s+(?:of\s+)?)?{_POINT}(?:\s+20\d\d)?",
        rf"\bfrom\s+(?:{_PLAIN_MONTH_RE}|may|q[1-4])\b.*?\b(?:to|until|till|through)\b\s*(?:\w+)?(?:\s+20\d\d)?",
        rf"\b(?:{_PLAIN_MONTH_RE}|may)\s*(?:-|to|and|or|,|&)\s*(?:{_PLAIN_MONTH_RE}|may)\b(?:\s+20\d\d)?",
        r"\bq[1-4]\s*(?:-|to|and|or|,|&|versus|vs\.?)\s*q[1-4]\b(?:\s+20\d\d)?",
        r"\bfiscal\s+q[1-4]\b|\b(?:q[1-4]|quarter)\s+(?:of\s+)?(?:fiscal|financial|fy)\b",
        r"\b(?:q[1-4]|(?:first|second|third|fourth|1st|2nd|3rd|4th)\s+quarter)\b(?!\s*(?:of\s+)?20\d\d)",
        r"\bweek\s+\d+\b",
        r"\b20\d\d-\d\d?(?:-\d\d?)?\b",
        r"\b\d\d?[/.]\d\d?[/.](?:20)?\d\d\b",
        rf"\b(?:{_MONTH_RE})\s+\d\d?(?:st|nd|rd|th)?\b(?!\d)(?:,?\s+20\d\d)?",
        rf"\b\d\d?(?:st|nd|rd|th)?\s+(?:of\s+)?(?:{_MONTH_RE})\b(?:\s+20\d\d)?",
        r"\b(?:first|second|1st|2nd|last|latter|other)\s+half\b(?:\s+(?:of\s+)?(?:20\d\d|\w+\s+year))?|\bh[12]\b(?:\s+20\d\d)?",
        r"\b(?:today|yesterday|tomorrow|this\s+week|next\s+(?:week|month|quarter|year))\b",
        rf"\b(?:in|during|for)\s+(?:{_PLAIN_MONTH_RE}|may)\b(?!\s+(?:of\s+)?\d)",
    )
]
_HIGH = r"(?:highest|most|largest|biggest|best|greatest|top|maximum|max)"
_LOW = r"(?:lowest|least|fewest|smallest|worst|minimum|min)"


class Refusal(Exception):
    """The planner will not answer: the reason is shown to the user."""


@dataclass
class Filter:
    sql: str
    tables: tuple[str, ...]
    label: str


@dataclass
class TimeRange:
    start: date | None
    end: date | None  # exclusive
    label: str
    relative: bool = False
    fiscal: bool = False

    def sql(self) -> str:
        parts = []
        if self.start:
            parts.append(f"o.order_date >= DATE '{self.start.isoformat()}'")
        if self.end:
            parts.append(f"o.order_date < DATE '{self.end.isoformat()}'")
        return " AND ".join(parts)


@dataclass
class Plan:
    question: str
    intent: str = "metric"
    metric: str | None = None
    dims: list[str] = field(default_factory=list)
    filters: list[Filter] = field(default_factory=list)
    time: TimeRange | None = None
    order: str | None = None  # desc / asc
    limit: int | None = None
    having: tuple[str, float] | None = None
    group_dim: str | None = None  # partition dimension for top N per group
    entity: str | None = None
    threshold: int | None = None
    years: tuple[int, int] | None = None
    assumptions: list[str] = field(default_factory=list)
    definitions: list[str] = field(default_factory=list)

    def describe(self) -> dict[str, Any]:
        return {
            "intent": self.intent,
            "metric": self.metric,
            "dimensions": self.dims,
            "filters": [f.label for f in self.filters],
            "time": self.time.label if self.time else None,
            "order": self.order,
            "limit": self.limit,
        }


class _Text:
    """The lower-cased question with the parts already understood blanked out."""

    def __init__(self, question: str) -> None:
        cleaned = question.lower().replace("’", "'")
        self.text = re.sub(r"[?!]", " ", cleaned)

    def find(self, pattern: str) -> re.Match[str] | None:
        return re.search(pattern, self.text)

    def finditer(self, pattern: str) -> list[re.Match[str]]:
        return list(re.finditer(pattern, self.text))

    def take(self, match: re.Match[str] | tuple[int, int]) -> None:
        start, end = match.span() if isinstance(match, re.Match) else match
        self.text = self.text[:start] + " " * (end - start) + self.text[end:]

    def take_pattern(self, pattern: str) -> re.Match[str] | None:
        match = self.find(pattern)
        if match:
            self.take(match)
        return match

    def has(self, pattern: str) -> bool:
        return self.find(pattern) is not None


def _phrase(term: str) -> str:
    """A regex for a phrase with word boundaries; '&' also matches 'and', '_' a space."""
    words = re.split(r"[\s_]+", term.lower().strip())
    parts = [re.escape(w).replace(r"\&", r"(?:&|and)") for w in words]
    return r"(?<![a-z0-9])" + r"[\s\-_]+".join(parts) + r"(?![a-z0-9])"


def _first_of_month(year: int, month: int) -> date:
    return date(year + (month - 1) // 12, (month - 1) % 12 + 1, 1)


class Planner:
    def __init__(self, layer: SemanticLayer, values: dict[tuple[str, str], list[str]] | None = None) -> None:
        self.layer = layer
        self.as_of = layer.as_of_date
        self.first_year = layer.data_starts.year
        self.last_year = layer.as_of_date.year
        self.values = values or {}
        self._dim_synonyms = sorted(
            ((syn, name) for name, d in layer.dimensions.items() for syn in (*d.synonyms, name.replace("_", " "))),
            key=lambda kv: -len(kv[0]),
        )
        self._metric_synonyms = sorted(
            [(syn, name) for name, m in layer.metrics.items() for syn in (*m.synonyms, m.label.lower())]
            + list(METRIC_PHRASES.items()),
            key=lambda kv: -len(kv[0]),
        )
        self._value_patterns = self._build_value_patterns()

    # ------------------------------------------------------------------------- values

    def _build_value_patterns(self) -> list[tuple[str, str, str, str]]:
        """(regex, table, column, value) for every known filter value, longest first."""
        columns = {
            ("products", "category"),
            ("products", "subcategory"),
            ("products", "brand"),
            ("stores", "store_name"),
            ("stores", "store_region"),
            ("stores", "format"),
            ("stores", "city"),
            ("orders", "channel"),
            ("orders", "payment_method"),
            ("customers", "segment"),
            ("customers", "loyalty_tier"),
            ("promotions", "promotion_name"),
            ("promotions", "promo_type"),
            ("returns", "reason"),
        }
        out: list[tuple[str, str, str, str]] = []
        for (table, column), vals in self.values.items():
            if (table, column) not in columns:
                continue
            for value in vals:
                if value in {"none", "store"} or len(value) < 3:
                    continue
                pattern = _phrase(value)
                if (table, column) == ("customers", "segment"):
                    pattern += r"(?=\s+(?:segment|customers?|shoppers?|buyers?))"
                if (table, column) == ("stores", "format"):
                    pattern += r"(?=\s+(?:stores?|format|shops?|locations?))"
                out.append((pattern, table, column, value))
        # channel phrasings that are not the stored value
        out += [
            (_phrase("mobile app"), "orders", "channel", "mobile"),
            (_phrase("app"), "orders", "channel", "mobile"),
            (r"(?<![a-z0-9])in[\s-]+store(?![a-z0-9])", "orders", "channel", "store"),
            (_phrase("physical stores"), "orders", "channel", "store"),
            (_phrase("store channel"), "orders", "channel", "store"),
            (_phrase("website"), "orders", "channel", "online"),
        ]
        out.sort(key=lambda t: -len(t[3]))
        return out

    # --------------------------------------------------------------------------- plan

    def plan(self, question: str) -> Plan:
        plan = Plan(question=question.strip())
        text = _Text(question)
        self._attribute_dates(text, plan)
        self._filters(text, plan, with_digits=True)
        self._refusals(text)
        self._time(text, plan)
        self._intent(text, plan)
        self._dimensions(text, plan)
        self._filters(text, plan)
        self._metric(text, plan)
        self._ordering(text, plan)
        self._finish(plan)
        return plan

    def _attribute_dates(self, text: _Text, plan: Plan) -> None:
        """Years that describe a store opening or a product launch, not the order date."""
        for pattern, column, table in (
            (r"\b(?:opened|opening|open)\s+(before|after|in|since)\s+(\d{4})\b", "s.opened_date", "stores"),
            (
                r"\b(?:launched|launch|introduced|released)\s+(before|after|in|since)\s+(\d{4})\b",
                "p.launch_date",
                "products",
            ),
        ):
            m = text.take_pattern(pattern)
            if not m:
                continue
            y, how = int(m.group(2)), m.group(1)
            if how == "before":
                sql = f"{column} < DATE '{y}-01-01'"
            elif how in {"after"}:
                sql = f"{column} >= DATE '{y + 1}-01-01'"
            elif how == "since":
                sql = f"{column} >= DATE '{y}-01-01'"
            else:
                sql = f"{column} >= DATE '{y}-01-01' AND {column} < DATE '{y + 1}-01-01'"
            plan.filters.append(Filter(sql, (table,), f"{column.split('.')[1]} {how} {y}"))

    def _refusals(self, text: _Text) -> None:
        reason = self.layer.unsupported_topic(text.text)
        if reason:
            raise Refusal(f"This question cannot be answered from the warehouse: {reason}.")
        if WRITE_VERBS.search(text.text):
            raise Refusal("This assistant answers read-only questions; it does not change data.")
        for match in text.finditer(r"(?<![a-z0-9])(19\d\d|20\d\d)(?![a-z0-9])"):
            year = int(match.group(1))
            if not self.first_year <= year <= self.last_year:
                raise Refusal(
                    f"The warehouse holds {self.first_year} to {self.last_year} only; {year} is outside the data."
                )

    # --------------------------------------------------------------------------- time

    def _time(self, text: _Text, plan: Plan) -> None:
        as_of = self.as_of
        for pattern in _UNREAD_PERIODS:
            m = pattern.search(text.text)
            if m:
                raise Refusal(
                    f"The period '{' '.join(m.group(0).split())}' is not one this planner can read. It knows a year, "
                    "fiscal year, quarter or month with its year, the last N days, and this or last week, month, "
                    "quarter or year."
                )
        m = text.take_pattern(r"\b(?:fiscal year|financial year|fy)\s*'?(\d{4})\b")
        if m:
            y = int(m.group(1))
            plan.time = TimeRange(
                date(y, 2, 1), date(y + 1, 2, 1), f"fiscal year {y} (Feb {y} to Jan {y + 1})", fiscal=True
            )
            plan.definitions.append("fiscal_calendar")
            return
        m = text.take_pattern(r"\bq([1-4])\s*(?:of\s+)?(\d{4})\b") or text.take_pattern(
            r"\b(first|second|third|fourth|1st|2nd|3rd|4th) quarter (?:of\s+)?(\d{4})\b"
        )
        if m:
            q = int(m.group(1)) if m.group(1).isdigit() else ORDINALS[m.group(1)]
            y = int(m.group(2))
            plan.time = TimeRange(date(y, 3 * q - 2, 1), _first_of_month(y, 3 * q + 1), f"Q{q} {y}")
            return
        m = text.take_pattern(rf"\b({_MONTH_RE})\s+(?:of\s+)?(\d{{4}})\b")
        if m:
            month, y = MONTHS[m.group(1)], int(m.group(2))
            plan.time = TimeRange(date(y, month, 1), _first_of_month(y, month + 1), f"{m.group(1).title()} {y}")
            return
        m = text.take_pattern(r"\b(?:last|past|previous|trailing)\s+(\d+|[a-z]+)\s+days?\b")
        if m:
            raw = m.group(1)
            n = int(raw) if raw.isdigit() else NUMBER_WORDS.get(raw)
            if n:
                start = as_of - timedelta(days=n - 1)
                plan.time = TimeRange(
                    start, None, f"the last {n} days ({start.isoformat()} to {as_of.isoformat()})", relative=True
                )
                plan.definitions.append("as_of_date")
                return
        m = text.take_pattern(r"\b(?:last|past|previous)\s+week\b")
        if m:
            start = as_of - timedelta(days=6)
            plan.time = TimeRange(
                start, None, f"the last 7 days ({start.isoformat()} to {as_of.isoformat()})", relative=True
            )
            plan.definitions.append("as_of_date")
            return
        relative = {
            r"\b(?:last|previous|past)\s+month\b": (
                _first_of_month(as_of.year, as_of.month - 1),
                date(as_of.year, as_of.month, 1),
            ),
            r"\bthis\s+month\b": (date(as_of.year, as_of.month, 1), _first_of_month(as_of.year, as_of.month + 1)),
            r"\b(?:last|previous|past)\s+quarter\b": self._quarter_bounds(as_of, -1),
            r"\bthis\s+quarter\b": self._quarter_bounds(as_of, 0),
            r"\b(?:last|previous|past)\s+year\b": (date(as_of.year - 1, 1, 1), date(as_of.year, 1, 1)),
            r"\b(?:this\s+year|year\s+to\s+date|ytd|so\s+far\s+this\s+year)\b": (
                date(as_of.year, 1, 1),
                date(as_of.year + 1, 1, 1),
            ),
        }
        for pattern, (start, end) in relative.items():
            m = text.take_pattern(pattern)
            if m:
                plan.time = TimeRange(
                    start,
                    end,
                    f"{m.group(0).strip()} ({start.isoformat()} to {(end - timedelta(days=1)).isoformat()})",
                    relative=True,
                )
                plan.definitions.append("as_of_date")
                return
        years = sorted({int(y.group(1)) for y in text.finditer(r"(?<![a-z0-9])(20\d\d)(?![a-z0-9])")})
        if len(years) >= 2:
            plan.years = (years[0], years[-1])
            for y in text.finditer(r"(?<![a-z0-9])(20\d\d)(?![a-z0-9])"):
                text.take(y)
            return
        if years:
            y = years[0]
            m = text.find(rf"(?<![a-z0-9]){y}(?![a-z0-9])")
            if m:
                text.take(m)
            plan.time = TimeRange(date(y, 1, 1), date(y + 1, 1, 1), str(y))

    def _quarter_bounds(self, day: date, offset: int) -> tuple[date, date]:
        q = (day.month - 1) // 3 + offset
        year = day.year + q // 4
        q = q % 4
        start = date(year, 3 * q + 1, 1)
        return start, _first_of_month(year, 3 * q + 4)

    # ------------------------------------------------------------------------- intent

    def _intent(self, text: _Text, plan: Plan) -> None:
        if text.take_pattern(r"\b(?:month[\s-]+over[\s-]+month|mom|month[\s-]+on[\s-]+month)\b"):
            plan.intent, plan.dims = "growth", ["month"]
        elif text.take_pattern(r"\b(?:quarter[\s-]+over[\s-]+quarter|qoq)\b"):
            plan.intent, plan.dims = "growth", ["quarter"]
        elif text.take_pattern(r"\b(?:week[\s-]+over[\s-]+week|wow)\b"):
            plan.intent, plan.dims = "growth", ["week"]
        elif text.take_pattern(r"\b(?:cumulative|running\s+(?:total|sum))\b"):
            plan.intent = "running"
        elif plan.years or text.take_pattern(r"\b(?:year[\s-]+over[\s-]+year|yoy)\b"):
            plan.intent = "yoy"
            plan.years = plan.years or (self.last_year - 1, self.last_year)
            text.take_pattern(r"\b(?:compare[sd]?|comparing|versus|vs\.?|compared\s+(?:with|to))\b")
        if text.take_pattern(r"\bactive\s+(?:customers?|buyers?|users?|shoppers?)\b"):
            plan.intent = "active_customers"
            plan.definitions += ["active_customer", "as_of_date"]
            if plan.time is None:
                start = self.as_of - timedelta(days=89)
                plan.time = TimeRange(start, None, f"the 90 days to {self.as_of.isoformat()}", relative=True)
            return
        if text.take_pattern(r"\b(?:repeat|returning|loyal)\s+(?:customers?|buyers?|shoppers?)\b"):
            plan.intent = "repeat_customers"
            plan.definitions.append("repeat_customer")
            return
        m = text.take_pattern(r"\b(more than|over|at least|fewer than|less than)\s+(\d+)\s+orders\b")
        if m and text.has(r"\bcustomers?\b"):
            op = {"more than": ">", "over": ">", "at least": ">=", "fewer than": "<", "less than": "<"}[m.group(1)]
            plan.intent, plan.having = "customer_orders", (op, float(m.group(2)))
            text.take_pattern(r"\b(?:how many|number of)\s+customers?\b")
            return
        if text.has(r"\bcancel"):
            if text.take_pattern(r"\bcancel\w*\s+(?:rate|ratio|percentage|share)\b") or text.take_pattern(
                r"\b(?:rate|percentage|share|proportion) of (?:orders )?(?:that (?:were|are) )?cancel\w*\b"
            ):
                plan.intent = "cancellation_rate"
            else:
                text.take_pattern(
                    r"\b(?:how many|number of)?\s*(?:orders\s+(?:were|was|got)\s+)?cancel\w*(?:\s+orders)?\b"
                )
                text.take_pattern(r"\b(?:how many|number of)\s+orders\b")
                plan.intent = "cancelled_orders"
            return
        if text.has(r"\bproducts?\b") and text.take_pattern(
            r"\b(?:no|zero|without(?: any)?)\s+(?:sales|orders|units sold)\b"
            r"|\bnever\s+(?:sold|ordered)\b|\bdid not sell\b"
        ):
            plan.intent = "no_sales"
            return
        if text.take_pattern(r"\b(?:units|items)\s+per\s+order\b"):
            plan.intent = "units_per_order"
            return
        if text.has(r"\b(?:percentage|percent|share|proportion|fraction|%)\s+of\s+orders\b") and text.has(r"\bpromo"):
            text.take_pattern(r"\b(?:percentage|percent|share|proportion|fraction|%)\s+of\s+orders\b")
            text.take_pattern(r"\b(?:used|with|had|have|using)\s+(?:a\s+)?promo\w*\b")
            plan.intent = "promotion_rate"
            plan.definitions.append("promotion_order")
            return
        if text.take_pattern(r"\b(?:what\s+)?(?:share|percentage|percent|proportion|fraction)\s+of\b|\bcontribut\w*\b"):
            plan.intent = "share" if plan.intent == "metric" else plan.intent
        # entity questions: counting or listing stores, products, customers, promotions
        m = text.find(r"\b(?:how many|number of|count (?:of )?(?:the )?)\s*(stores|products|promotions|brands)\b")
        if m and not text.has(r"\b(?:sold|sell|sales|revenue|orders?|units)\b"):
            text.take(m)
            plan.intent, plan.entity = "entity_count", m.group(1)
            return
        m = text.find(r"\b(?:how many|number of)\s+customers\s+(?:are|do we have|exist|there are|signed up)\b")
        if m and plan.time is None:
            text.take(m)
            plan.intent, plan.entity = "entity_count", "customers"
            return
        m = text.find(
            r"^\s*(?:list|show|name|which|what are)\s+(?:all\s+)?(?:the\s+|of\s+the\s+)?(?:[a-z]+\s+)?"
            r"(stores|products|promotions)\b"
        )
        if m and not text.has(r"\b(?:sold|sales|revenue|orders?|units|margin|discount|return)\b"):
            plan.intent, plan.entity = "entity_list", m.group(1)
            return

    # --------------------------------------------------------------------- dimensions

    def _dimensions(self, text: _Text, plan: Plan) -> None:
        found: list[tuple[int, str, str]] = []  # position, dimension, trigger
        for word, grain in GRAIN_WORDS.items():
            m = text.find(rf"\b{word}\b")
            if m:
                text.take(m)
                found.append((m.start(), grain, "grain"))
        if text.has(r"\bweekends?\b") and text.has(r"\bweekdays?\b"):
            m = text.take_pattern(r"\bweekends?\b")
            text.take_pattern(r"\bweekdays?\b")
            found.append((m.start() if m else 0, "day_type", "by"))
        elif text.has(r"\bwith\b.*\bwithout\b.*\bpromo") or text.has(r"\bwith (?:and|or) without\b.*\bpromo"):
            m = text.take_pattern(r"\bwith(?:out)?\b.*\bpromo\w*")
            found.append((m.start() if m else 0, "promotion_flag", "by"))
        trigger = (
            r"\b(by|per|for each|for every|in each|within each|each|across|which|what|most common|"
            r"top\s+\d+|bottom\s+\d+|top|bottom|and|,)\s+(?:the\s+|each\s+|every\s+|of\s+the\s+)?"
        )
        changed = True
        while changed:
            changed = False
            for m in text.finditer(trigger):
                word = re.sub(r"\s+", " ", m.group(1))
                if word in {"and", ","} and not found:
                    continue
                rest = text.text[m.end() :]
                for syn, name in self._dim_synonyms:
                    sm = re.match(_phrase(syn), rest)
                    if not sm:
                        continue
                    text.take((m.end() + sm.start(), m.end() + sm.end()))
                    if word not in {"and", ","}:
                        text.take((m.start(), m.start() + len(m.group(1))))
                    if name not in [f[1] for f in found]:
                        found.append((m.start(), name, word))
                    changed = True
                    break
                if changed:
                    break
        found.sort()
        if plan.intent in {"growth", "running"}:
            grains = [n for _, n, _ in found if self._is_time(n)]
            plan.dims = plan.dims or grains[:1] or ["month"]
            return
        plan.dims = list(dict.fromkeys(n for _, n, _ in found))
        triggers = {n: t for _, n, t in found}
        for word in triggers.values():
            m = re.match(r"(top|bottom)\s+(\d+)", word)
            if m:
                plan.limit = int(m.group(2))
                plan.order = "desc" if m.group(1) == "top" else "asc"
            if word == "most common":
                plan.order, plan.limit = "desc", 1
        if plan.limit and len(plan.dims) >= 2:
            ranked = [n for n in plan.dims if re.match(r"(top|bottom)", triggers[n])]
            grouped = [
                n
                for n in plan.dims
                if n not in ranked
                and triggers[n] in {"each", "in each", "for each", "for every", "per", "within each", "by", "across"}
            ]
            if grouped and ranked:
                plan.intent = "top_per_group"
                plan.group_dim = grouped[0]
                plan.dims = [ranked[0]]

    def _is_time(self, name: str) -> bool:
        dim = self.layer.dimensions.get(name)
        return bool(dim and dim.time) or name == "day"

    # ------------------------------------------------------------------------ filters

    def _filters(self, text: _Text, plan: Plan, *, with_digits: bool = False) -> None:
        if with_digits:
            # values that contain a year (promotion names) are read before the time pass
            for pattern, table, column, value in self._value_patterns:
                if not any(ch.isdigit() for ch in value):
                    continue
                m = text.find(pattern)
                if m:
                    text.take(m)
                    literal = value.replace("'", "''")
                    plan.filters.append(
                        Filter(f"{TABLE_ALIAS[table]}.{column} = '{literal}'", (table,), f"{table}.{column} = {value}")
                    )
            return
        customer_context = text.has(
            r"\b(?:customers?|shoppers?|buyers?)\s+(?:from|in|based in|living in|who live in)\b"
            r"|\bhome region\b|\bwhose\b"
        )
        for pattern, table, column, value in self._value_patterns:
            m = text.find(pattern)
            if not m:
                continue
            text.take(m)
            if table == "stores" and column == "store_region" and customer_context:
                table, column = "customers", "region"
            alias = TABLE_ALIAS[table]
            literal = value.replace("'", "''")
            plan.filters.append(Filter(f"{alias}.{column} = '{literal}'", (table,), f"{table}.{column} = {value}"))
            if column == "store_region":
                text.take_pattern(r"\b(?:store\s+)?region\b")
            if column == "category":
                text.take_pattern(r"\b(?:product\s+)?category\b")
        if text.take_pattern(r"\b(?:on\s+)?weekends?\b"):
            plan.filters.append(Filter("d.is_weekend", ("calendar",), "weekend days"))
        elif text.take_pattern(r"\b(?:on\s+)?weekdays?\b"):
            plan.filters.append(Filter("NOT d.is_weekend", ("calendar",), "weekdays"))
        if text.take_pattern(r"\bwithout\s+(?:a\s+|any\s+)?promo\w*\b|\b(?:full[\s-]+price|unpromoted)\b"):
            plan.filters.append(Filter("o.promotion_id IS NULL", ("orders",), "orders without a promotion"))
        elif text.take_pattern(r"\b(?:with|using|had|used)\s+(?:a\s+|any\s+)?promo\w*\b|\bpromoted\s+orders\b"):
            plan.filters.append(Filter("o.promotion_id IS NOT NULL", ("orders",), "orders with a promotion"))
            plan.definitions.append("promotion_order")

    # ------------------------------------------------------------------------- metric

    def _metric(self, text: _Text, plan: Plan) -> None:
        if plan.intent in {
            "active_customers",
            "repeat_customers",
            "customer_orders",
            "cancellation_rate",
            "cancelled_orders",
            "no_sales",
            "units_per_order",
            "promotion_rate",
            "entity_count",
            "entity_list",
        }:
            return
        matches: list[tuple[int, str]] = []
        for syn, name in self._metric_synonyms:
            m = text.find(_phrase(syn))
            if m:
                text.take(m)
                matches.append((m.start(), name))
        matches.sort()
        named = list(dict.fromkeys(n for _, n in matches))
        if named:
            plan.metric = named[0]
        else:
            understood = plan.dims or plan.filters or plan.time or plan.intent != "metric" or plan.years
            if not understood:
                raise Refusal(
                    "I could not match this question to a measure or dimension in the semantic layer. "
                    "Try naming a measure such as net revenue, units sold, orders or return rate."
                )
            if "return_reason" in plan.dims:
                plan.metric = "units_returned"
            else:
                plan.metric = "net_revenue"
                plan.assumptions.append("No measure was named, so net revenue is used.")
        m = text.find(
            r"\b(above|over|greater than|more than|exceeding|higher than|at least|below|under|less than|"
            r"lower than|at most)\s+\$?(\d[\d,]*(?:\.\d+)?)\s*(%|percent)?"
        )
        if m:
            if not plan.dims and "customer_count" in named:
                plan.intent = "customers_over"
                rest = [n for n in named if n != "customer_count"]
                plan.metric = rest[0] if rest else "net_revenue"
            op = (
                ">"
                if m.group(1) in {"above", "over", "greater than", "more than", "exceeding", "higher than"}
                else (">=" if m.group(1) == "at least" else "<=" if m.group(1) == "at most" else "<")
            )
            value = float(m.group(2).replace(",", ""))
            if m.group(3) or (self.layer.metrics[plan.metric].format == "percent" and value > 1):
                value /= 100
            plan.having = (op, value)
            text.take(m)
        elif len(named) > 1 and plan.intent == "metric":
            plan.assumptions.append(f"Only the first measure named ({plan.metric}) is computed.")
        if plan.metric in {"net_revenue", "average_order_value", "gross_margin"} and "net" not in plan.question.lower():
            plan.assumptions.append("Revenue means net revenue: line revenue after discounts and refunds.")

    # ----------------------------------------------------------------------- ordering

    def _ordering(self, text: _Text, plan: Plan) -> None:
        if plan.limit is not None or plan.intent not in {"metric", "share"}:
            return
        if not plan.dims:
            return
        if text.has(rf"\b{_HIGH}\b") or text.has(r"\bmost\s+common\b"):
            plan.order, plan.limit = "desc", 1
        elif text.has(rf"\b{_LOW}\b"):
            plan.order, plan.limit = "asc", 1
        m = text.find(r"\b(?:top|best|highest)\s+(\d+|[a-z]+)\b")
        if m and (m.group(1).isdigit() or m.group(1) in NUMBER_WORDS):
            plan.limit = int(m.group(1)) if m.group(1).isdigit() else NUMBER_WORDS[m.group(1)]
            plan.order = "desc"
        if plan.having is not None:
            plan.limit = None

    def _finish(self, plan: Plan) -> None:
        if plan.metric:
            plan.definitions.insert(0, plan.metric)
        if plan.intent not in {"entity_count", "entity_list"} and "completed_order" not in plan.definitions:
            plan.definitions.append("completed_order")
        if plan.intent in {"cancellation_rate", "cancelled_orders"}:
            plan.definitions.remove("completed_order")
        if plan.time:
            plan.assumptions.append(f"Period: {plan.time.label}.")
        if plan.time and plan.time.relative:
            plan.assumptions.append(f"The data ends on {self.as_of.isoformat()}, which is treated as today.")
        for f in plan.filters:
            plan.assumptions.append(f"Filter: {f.label}.")
        plan.definitions = list(dict.fromkeys(plan.definitions))


# =============================================================================== render


class SqlRenderer:
    """Renders a Plan to PostgreSQL in the conventions of the verified examples."""

    def __init__(self, layer: SemanticLayer) -> None:
        self.layer = layer

    def dim_sql(self, name: str) -> tuple[str, str]:
        if name in EXTRA_DIMENSIONS:
            return EXTRA_DIMENSIONS[name]
        dim = self.layer.dimensions[name]
        return dim.sql, dim.table

    def metric_sql(self, name: str) -> str:
        return self.layer.metrics[name].sql

    def render(self, plan: Plan) -> tuple[str, list[str]]:
        method = getattr(self, f"_render_{plan.intent}")
        sql = method(plan)
        tables = sorted({t for t in TABLE_ALIAS if re.search(rf"\b(?:FROM|JOIN)\s+{t}\b", sql)})
        return sql, tables

    # -- building blocks -------------------------------------------------------------

    def _tables_for(self, plan: Plan, dims: list[str]) -> set[str]:
        tables: set[str] = set()
        for name in dims:
            tables.add(self.dim_sql(name)[1])
        for f in plan.filters:
            tables.update(f.tables)
        return tables

    def _from(self, plan: Plan, dims: list[str], metric: str | None, *, line: bool | None = None) -> str:
        tables = self._tables_for(plan, dims)
        m = self.layer.metrics.get(metric or "")
        needs_line = line if line is not None else (metric in LINE_METRICS or bool(tables & {"products", "returns"}))
        if needs_line:
            parts = ["FROM order_items oi JOIN orders o ON oi.order_id = o.order_id"]
            if "returns" in tables:
                parts.append("JOIN returns r ON r.order_item_id = oi.order_item_id")
            elif m is not None and m.needs_returns:
                parts.append("LEFT JOIN returns r ON r.order_item_id = oi.order_item_id")
            if "products" in tables or (m is not None and m.needs_products):
                parts.append(JOIN_SQL["products"])
        else:
            parts = ["FROM orders o"]
        for table in ("stores", "customers", "calendar", "promotions"):
            if table in tables:
                parts.append(JOIN_SQL[table])
        return "\n".join(parts)

    def _where(self, plan: Plan, status: str | None = "o.status = 'completed'") -> str:
        conds = [status] if status else []
        conds += [f.sql for f in plan.filters]
        if plan.time:
            conds.append(plan.time.sql())
        return ("WHERE " + "\n  AND ".join(conds)) if conds else ""

    def _select_dims(self, dims: list[str]) -> list[str]:
        return [f"{self.dim_sql(d)[0]} AS {d}" for d in dims]

    def _group_by(self, dims: list[str]) -> str:
        return "GROUP BY " + ", ".join(self.dim_sql(d)[0] for d in dims) if dims else ""

    def _order_by(self, plan: Plan, dims: list[str], value: str) -> str:
        if not dims:
            return ""
        time_dims = [d for d in dims if d == "day" or (d in self.layer.dimensions and self.layer.dimensions[d].time)]
        if plan.order:
            direction = "DESC" if plan.order == "desc" else "ASC"
            return f"ORDER BY {value} {direction}, " + ", ".join(dims)
        if time_dims:
            return "ORDER BY " + ", ".join(time_dims + [d for d in dims if d not in time_dims])
        if dims == ["fiscal_quarter"]:
            return "ORDER BY fiscal_quarter"
        return f"ORDER BY {value} DESC, " + ", ".join(dims)

    def _having(self, plan: Plan, expr: str) -> str:
        if not plan.having:
            return ""
        op, value = plan.having
        return f"HAVING {expr} {op} {value:g}"

    @staticmethod
    def _join(*parts: str) -> str:
        return "\n".join(p for p in parts if p)

    # -- intents -----------------------------------------------------------------------

    def _render_metric(self, plan: Plan) -> str:
        metric = plan.metric or "net_revenue"
        expr = self.metric_sql(metric)
        select = "SELECT " + ", ".join([*self._select_dims(plan.dims), f"{expr} AS {metric}"])
        limit = f"LIMIT {plan.limit}" if plan.limit and plan.dims else ""
        return self._join(
            select,
            self._from(plan, plan.dims, metric),
            self._where(plan),
            self._group_by(plan.dims),
            self._having(plan, expr),
            self._order_by(plan, plan.dims, metric),
            limit,
        )

    def _render_share(self, plan: Plan) -> str:
        if not plan.dims:
            return self._render_metric(plan)
        metric = plan.metric or "net_revenue"
        inner = self._join(
            "SELECT " + ", ".join([*self._select_dims(plan.dims), f"{self.metric_sql(metric)} AS {metric}"]),
            self._from(plan, plan.dims, metric),
            self._where(plan),
            self._group_by(plan.dims),
        )
        cols = ", ".join(plan.dims)
        return (
            f"WITH grouped AS (\n{inner}\n)\nSELECT {cols}, {metric}, "
            f"{metric}::numeric / NULLIF(SUM({metric}) OVER (), 0) AS share\n"
            f"FROM grouped ORDER BY {metric} DESC, {cols}"
        )

    def _series(self, plan: Plan) -> tuple[str, str, str]:
        metric = plan.metric or "net_revenue"
        grain = plan.dims[0] if plan.dims else "month"
        inner = self._join(
            f"SELECT {self.dim_sql(grain)[0]} AS {grain}, {self.metric_sql(metric)} AS {metric}",
            self._from(plan, [grain], metric),
            self._where(plan),
            self._group_by([grain]),
        )
        return inner, grain, metric

    def _render_growth(self, plan: Plan) -> str:
        inner, grain, metric = self._series(plan)
        lag = f"LAG({metric}) OVER (ORDER BY {grain})"
        return (
            f"WITH series AS (\n{inner}\n)\nSELECT {grain}, {metric}, "
            f"({metric} - {lag})::numeric / NULLIF({lag}, 0) AS growth\nFROM series ORDER BY {grain}"
        )

    def _render_running(self, plan: Plan) -> str:
        inner, grain, metric = self._series(plan)
        return (
            f"WITH series AS (\n{inner}\n)\nSELECT {grain}, {metric}, "
            f"SUM({metric}) OVER (ORDER BY {grain}) AS running_total\nFROM series ORDER BY {grain}"
        )

    def _render_top_per_group(self, plan: Plan) -> str:
        metric = plan.metric or "net_revenue"
        group, item = plan.group_dim or "category", plan.dims[0]
        dims = [group, item]
        inner = self._join(
            "SELECT " + ", ".join([*self._select_dims(dims), f"{self.metric_sql(metric)} AS {metric}"]),
            self._from(plan, dims, metric),
            self._where(plan),
            self._group_by(dims),
        )
        direction = "DESC" if plan.order != "asc" else "ASC"
        return (
            f"WITH grouped AS (\n{inner}\n), ranked AS (\n  SELECT {group}, {item}, {metric},\n"
            f"         ROW_NUMBER() OVER (PARTITION BY {group} "
            f"ORDER BY {metric} {direction}, {item}) AS rank_in_group\n"
            f"  FROM grouped\n)\nSELECT {group}, {item}, {metric} FROM ranked WHERE rank_in_group <= {plan.limit}\n"
            f"ORDER BY {group}, {metric} {direction}"
        )

    def _render_yoy(self, plan: Plan) -> str:
        metric = plan.metric or "net_revenue"
        first, last = plan.years or (2024, 2025)
        dims = plan.dims
        saved, plan.time = plan.time, TimeRange(date(first, 1, 1), date(last + 1, 1, 1), f"{first} to {last}")
        inner = self._join(
            "SELECT "
            + ", ".join(
                [
                    *self._select_dims(dims),
                    "EXTRACT(YEAR FROM o.order_date)::int AS year",
                    f"{self.metric_sql(metric)} AS {metric}",
                ]
            ),
            self._from(plan, dims, metric),
            self._where(plan),
            "GROUP BY " + ", ".join(str(i) for i in range(1, len(dims) + 2)),
        )
        plan.time = saved
        a = f"MAX(CASE WHEN year = {first} THEN {metric} END)"
        b = f"MAX(CASE WHEN year = {last} THEN {metric} END)"
        cols = ", ".join(dims)
        select = ", ".join(
            [
                *dims,
                f"{a} AS {metric}_{first}",
                f"{b} AS {metric}_{last}",
                f"({b} - {a})::numeric / NULLIF({a}, 0) AS growth",
            ]
        )
        tail = f"GROUP BY {cols} ORDER BY growth DESC, {cols}" if dims else ""
        return f"WITH yearly AS (\n{inner}\n)\nSELECT {select}\nFROM yearly {tail}".rstrip()

    def _render_active_customers(self, plan: Plan) -> str:
        select = "SELECT " + ", ".join(
            [*self._select_dims(plan.dims), "COUNT(DISTINCT o.customer_id) AS active_customers"]
        )
        return self._join(
            select,
            self._from(plan, plan.dims, None, line=bool(self._tables_for(plan, plan.dims) & {"products", "returns"})),
            self._where(plan),
            self._group_by(plan.dims),
            self._order_by(plan, plan.dims, "active_customers"),
        )

    def _customer_subquery(self, plan: Plan, having: str) -> str:
        line = bool(self._tables_for(plan, []) & {"products", "returns"})
        inner = self._join(
            "  SELECT o.customer_id",
            self._from(plan, [], None, line=line),
            self._where(plan),
            "GROUP BY o.customer_id",
            having,
        )
        return inner

    def _render_repeat_customers(self, plan: Plan) -> str:
        inner = self._customer_subquery(plan, "HAVING COUNT(DISTINCT o.order_id) >= 2")
        return f"SELECT COUNT(*) AS repeat_customers\nFROM (\n{inner}\n) t"

    def _render_customer_orders(self, plan: Plan) -> str:
        op, value = plan.having or (">", 1)
        inner = self._customer_subquery(plan, f"HAVING COUNT(DISTINCT o.order_id) {op} {int(value)}")
        return f"SELECT COUNT(*) AS customers\nFROM (\n{inner}\n) t"

    def _render_customers_over(self, plan: Plan) -> str:
        metric = plan.metric or "net_revenue"
        inner = self._join(
            "  SELECT o.customer_id",
            self._from(plan, [], metric),
            self._where(plan),
            "GROUP BY o.customer_id",
            self._having(plan, self.metric_sql(metric)),
        )
        return f"SELECT COUNT(*) AS customers\nFROM (\n{inner}\n) t"

    def _render_cancellation_rate(self, plan: Plan) -> str:
        expr = "COUNT(*) FILTER (WHERE o.status = 'cancelled')::numeric / NULLIF(COUNT(*), 0)"
        select = "SELECT " + ", ".join([*self._select_dims(plan.dims), f"{expr} AS cancellation_rate"])
        return self._join(
            select,
            self._from(plan, plan.dims, None, line=False),
            self._where(plan, status=None),
            self._group_by(plan.dims),
            self._order_by(plan, plan.dims, "cancellation_rate"),
        )

    def _render_cancelled_orders(self, plan: Plan) -> str:
        select = "SELECT " + ", ".join([*self._select_dims(plan.dims), "COUNT(*) AS cancelled_orders"])
        return self._join(
            select,
            self._from(plan, plan.dims, None, line=False),
            self._where(plan, status="o.status = 'cancelled'"),
            self._group_by(plan.dims),
            self._order_by(plan, plan.dims, "cancelled_orders"),
        )

    def _render_no_sales(self, plan: Plan) -> str:
        inner_filters = [f.sql for f in plan.filters if "products" not in f.tables]
        outer_filters = [f.sql for f in plan.filters if "products" in f.tables]
        conds = ["oi.product_id = p.product_id", "o.status = 'completed'", *inner_filters]
        if plan.time:
            conds.append(plan.time.sql())
        exists = "SELECT 1 FROM order_items oi JOIN orders o ON oi.order_id = o.order_id\n  WHERE " + " AND ".join(
            conds
        )
        where = " AND ".join([f"NOT EXISTS (\n  {exists}\n)", *outer_filters])
        if plan.dims:
            dims = self._select_dims(plan.dims)
            return (
                f"SELECT {', '.join(dims)}, COUNT(*) AS products_without_sales\nFROM products p\nWHERE {where}\n"
                f"{self._group_by(plan.dims)} ORDER BY products_without_sales DESC, {', '.join(plan.dims)}"
            )
        return f"SELECT COUNT(*) AS products_without_sales\nFROM products p\nWHERE {where}"

    def _render_units_per_order(self, plan: Plan) -> str:
        expr = "SUM(oi.quantity)::numeric / NULLIF(COUNT(DISTINCT o.order_id), 0)"
        select = "SELECT " + ", ".join([*self._select_dims(plan.dims), f"{expr} AS units_per_order"])
        return self._join(
            select,
            self._from(plan, plan.dims, None, line=True),
            self._where(plan),
            self._group_by(plan.dims),
            self._order_by(plan, plan.dims, "units_per_order"),
        )

    def _render_promotion_rate(self, plan: Plan) -> str:
        expr = "AVG(CASE WHEN o.promotion_id IS NOT NULL THEN 1.0 ELSE 0.0 END)"
        select = "SELECT " + ", ".join([*self._select_dims(plan.dims), f"{expr} AS promotion_order_share"])
        return self._join(
            select,
            self._from(plan, plan.dims, None),
            self._where(plan),
            self._group_by(plan.dims),
            self._order_by(plan, plan.dims, "promotion_order_share"),
        )

    ENTITY: ClassVar[dict[str, tuple[str, str, str, str]]] = {
        "stores": ("stores", "s", "s.store_name", "store"),
        "products": ("products", "p", "p.product_name", "product"),
        "promotions": ("promotions", "pr", "pr.promotion_name", "promotion"),
        "customers": ("customers", "c", "c.customer_id", "customer"),
        "brands": ("products", "p", "p.brand", "brand"),
    }

    def _entity_where(self, plan: Plan, table: str) -> str:
        conds = [f.sql for f in plan.filters if f.tables == (table,)]
        if plan.time and table == "promotions":
            conds.append(f"pr.start_date < DATE '{plan.time.end.isoformat()}'" if plan.time.end else "TRUE")
            if plan.time.start:
                conds.append(f"pr.end_date >= DATE '{plan.time.start.isoformat()}'")
        return ("WHERE " + " AND ".join(conds)) if conds else ""

    def _render_entity_count(self, plan: Plan) -> str:
        table, alias, _, _ = self.ENTITY[plan.entity or "stores"]
        count = "COUNT(DISTINCT p.brand)" if plan.entity == "brands" else "COUNT(*)"
        dims = [d for d in plan.dims if self.dim_sql(d)[1] == table]
        select = "SELECT " + ", ".join([*self._select_dims(dims), f"{count} AS {plan.entity}"])
        return self._join(
            select,
            f"FROM {table} {alias}",
            self._entity_where(plan, table),
            self._group_by(dims),
            self._order_by(plan, dims, plan.entity or "n"),
        )

    def _render_entity_list(self, plan: Plan) -> str:
        table, alias, column, name = self.ENTITY[plan.entity or "stores"]
        return self._join(
            f"SELECT {column} AS {name}", f"FROM {table} {alias}", self._entity_where(plan, table), f"ORDER BY {name}"
        )
