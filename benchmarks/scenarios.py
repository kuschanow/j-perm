"""Benchmark scenarios: input data, pure-Python reference, and one spec per tool.

Every scenario is a dict::

    {
      "title":   human name,
      "sizes":   list of N (records / orders) to run,
      "make":    N -> input document,
      "python":  input -> expected output (the reference),
      "tools":   {tool_name: factory} — factory() -> (setup_info, fn(doc) -> output),
      "skipped": {tool_name: reason it cannot express this scenario},
    }

A tool factory does its one-time work (compile / parse / build) eagerly and
returns a callable that performs ONE transformation of the input document.
The runner times that callable; the one-time work is timed separately.

All outputs must equal the Python reference (floats compared with a relative
tolerance) — the runner asserts that before timing anything.
"""
from __future__ import annotations

import asyncio
import random
import sys
from pathlib import Path

import os

ROOT = Path(__file__).resolve().parent.parent
#: where j-perm is imported from: the repo by default, or JPERM_ROOT (a directory
#: with the same layout, e.g. a `git archive <rev> src plugins` export).
JPERM_ROOT = Path(os.environ.get("JPERM_ROOT", ROOT)).resolve()
for p in (JPERM_ROOT / "plugins" / "j_perm_jmespath" / "src", JPERM_ROOT / "src"):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

import jmespath  # noqa: E402
import jq  # noqa: E402
import jsonata  # noqa: E402
import json_logic  # noqa: E402
from glom import glom, T, Iter  # noqa: E402
from glom.grouping import Group  # noqa: E402
from glom.reduction import Count, Sum  # noqa: E402

from j_perm import EngineBuilder, build_default_engine, build_default_async_engine  # noqa: E402
from j_perm_jmespath import JmesPathPlugin  # noqa: E402

# ─────────────────────────────────────────────────────────────────────────────
# Input data (deterministic)
# ─────────────────────────────────────────────────────────────────────────────

FIRST = ["Ann", "Bob", "Cid", "Dana", "Eve", "Finn", "Gus", "Hana", "Ivo", "Jill"]
LAST = ["Lee", "Moss", "Nye", "Ortiz", "Park", "Quinn", "Rossi", "Stone"]
CITIES = ["Berlin", "Paris", "Madrid", "Rome", "Vienna", "Prague", "Oslo", "Lisbon"]


def make_record(i: int, rng: random.Random) -> dict:
    return {
        "id": i,
        "first": rng.choice(FIRST),
        "last": rng.choice(LAST),
        "age": rng.randint(5, 80),
        "email": f"user{i}@example.com",
        "active": rng.random() < 0.6,
        "price": rng.randint(1, 500),
        "qty": rng.randint(1, 10),
        "address": {"city": rng.choice(CITIES), "zip": f"{rng.randint(10000, 99999)}",
                    "country": "EU"},
        "tags": rng.sample(["a", "b", "c", "d", "e"], 2),
    }


def make_records(n: int) -> dict:
    rng = random.Random(1234 + n)
    return {"records": [make_record(i, rng) for i in range(n)]}


def make_orders(n: int) -> dict:
    rng = random.Random(99 + n)
    orders = []
    for i in range(n):
        orders.append({
            "order": {
                "id": f"ORD-{i}",
                "customer": {
                    "profile": {"name": {"first": rng.choice(FIRST), "last": rng.choice(LAST)},
                                "email": f"c{i}@example.com"},
                    "tier": rng.choice(["gold", "silver", "basic"]),
                },
                "shipping": {"address": {"street": "Main 1", "city": rng.choice(CITIES),
                                         "country": "EU"},
                             "method": rng.choice(["express", "standard"])},
                "lines": [{"product": {"sku": f"SKU-{rng.randint(1, 999)}", "title": "x"},
                           "quantity": rng.randint(1, 5)} for _ in range(3)],
            },
            "meta": {"source": {"system": "shop"}, "trace": {"id": f"t{i}"}},
        })
    return {"orders": orders}


def make_single(_n: int) -> dict:
    return make_record(7, random.Random(7))


# ─────────────────────────────────────────────────────────────────────────────
# j-perm engines (built once, shared by every scenario)
# ─────────────────────────────────────────────────────────────────────────────

ENGINE = build_default_engine()
LITERAL_ENGINE = EngineBuilder(data="literal").build()
ASYNC_ENGINE = build_default_async_engine()
JMES_ENGINE = EngineBuilder().use(JmesPathPlugin()).build()
_LOOP = asyncio.new_event_loop()

#: an outermost sandbox the host imposes (used by the "j-perm sandbox" variant).
POLICY = {
    "read": {"deny": ["/internal", "secrets:"]},
    "ops": {"deny": ["while", "exec"]},
    "functions": {"deny": ["*"]},
}


def jperm_variants(json_spec, text_spec, *, extra=()):
    """The standard set of j-perm variants for one scenario.

    * ``j-perm``                 — ``engine.apply(json_spec)``, interpreted every call
    * ``j-perm compiled``        — ``engine.compile(json_spec)`` once, ``.apply`` per call
    * ``j-perm text``            — ``engine.apply(text_spec)``: text parsed every call
    * ``j-perm text compiled``   — ``engine.compile(text_spec)`` once
    * ``j-perm literal compiled``— ``EngineBuilder(data="literal")`` engine, compiled
    """
    def interp():
        return {}, lambda doc: ENGINE.apply(json_spec, source=doc, dest={})

    def compiled():
        c = ENGINE.compile(json_spec)
        return {}, lambda doc: c.apply(source=doc, dest={})

    def text():
        return {}, lambda doc: ENGINE.apply(text_spec, source=doc, dest={})

    def text_compiled():
        c = ENGINE.compile(text_spec)
        return {}, lambda doc: c.apply(source=doc, dest={})

    def literal_compiled():
        c = LITERAL_ENGINE.compile(json_spec)
        return {}, lambda doc: c.apply(source=doc, dest={})

    out = {
        "j-perm": interp,
        "j-perm compiled": compiled,
        "j-perm text": text,
        "j-perm text compiled": text_compiled,
        "j-perm literal compiled": literal_compiled,
    }
    for name in extra:
        out[name] = EXTRA_VARIANTS[name](json_spec)
    return out


def _sandbox(json_spec):
    def f():
        c = ENGINE.compile(json_spec)
        return {}, lambda doc: c.apply(source=doc, dest={}, policy=POLICY)
    return f


def _async(json_spec):
    def f():
        c = ASYNC_ENGINE.compile(json_spec)
        return {}, lambda doc: _LOOP.run_until_complete(c.apply_async(source=doc, dest={}))
    return f


EXTRA_VARIANTS = {"j-perm sandbox compiled": _sandbox, "j-perm async compiled": _async}


def jq_tool(program):
    def f():
        p = jq.compile(program)
        return {}, lambda doc: p.input_value(doc).first()
    return f


def jmespath_tool(expr):
    def f():
        p = jmespath.compile(expr)
        return {}, lambda doc: p.search(doc)
    return f


def jsonata_tool(expr):
    def f():
        p = jsonata.Jsonata(expr)
        return {}, lambda doc: p.evaluate(doc)
    return f


def glom_tool(spec):
    def f():
        return {}, lambda doc: glom(doc, spec)
    return f


def compiled_jperm_on(engine, spec):
    def f():
        c = engine.compile(spec)
        return {}, lambda doc: c.apply(source=doc, dest={})
    return f


# ─────────────────────────────────────────────────────────────────────────────
# 1. Projection / rename
# ─────────────────────────────────────────────────────────────────────────────

def s1_python(doc):
    return {"people": [
        {"id": r["id"],
         "name": {"first": r["first"], "last": r["last"]},
         "email": r["email"],
         "location": {"city": r["address"]["city"], "zip": r["address"]["zip"]}}
        for r in doc["records"]]}


S1_JSON = {
    "op": "foreach", "in": "/records", "as": "r", "do": [
        {"/people[]": {
            "id": {"$ref": "&:/r/id"},
            "name": {"first": {"$ref": "&:/r/first"}, "last": {"$ref": "&:/r/last"}},
            "email": {"$ref": "&:/r/email"},
            "location": {"city": {"$ref": "&:/r/address/city"},
                         "zip": {"$ref": "&:/r/address/zip"}},
        }}
    ],
}
S1_TEXT = """
foreach r in /records {
    /people[] = {
        id: $(&:/r/id),
        name: {first: $(&:/r/first), last: $(&:/r/last)},
        email: $(&:/r/email),
        location: {city: $(&:/r/address/city), zip: $(&:/r/address/zip)}
    }
}
"""
# alternative idiom: a single $map value instead of a foreach loop
S1_MAP = {"/people": {"$map": {"in": {"$ref": "/records"}, "as": "r", "expr": S1_JSON["do"][0]["/people[]"]}}}
S1_JMES = "people: records[].{id: id, name: {first: first, last: last}, email: email, location: {city: address.city, zip: address.zip}}"

S1 = {
    "title": "Projection / rename",
    "sizes": [10, 1000, 10000],
    "make": make_records,
    "python": s1_python,
    "tools": {
        "jmespath": jmespath_tool("{" + S1_JMES + "}"),
        "glom": glom_tool({"people": ("records", [{
            "id": "id",
            "name": {"first": "first", "last": "last"},
            "email": "email",
            "location": {"city": "address.city", "zip": "address.zip"}}])}),
        "jq": jq_tool("{people: [.records[] | {id, name: {first, last}, email, "
                      "location: {city: .address.city, zip: .address.zip}}]}"),
        "jsonata": jsonata_tool('{"people": [records.{"id": id, "name": {"first": first, "last": last}, '
                                '"email": email, "location": {"city": address.city, "zip": address.zip}}]}'),
        **jperm_variants(S1_JSON, S1_TEXT, extra=("j-perm sandbox compiled",)),
        "j-perm $map compiled": compiled_jperm_on(ENGINE, S1_MAP),
        "j-perm + jmespath plugin": compiled_jperm_on(JMES_ENGINE, {
            "/people": "${?source.records[].{id: id, name: {first: first, last: last}, email: email, "
                       "location: {city: address.city, zip: address.zip}}}"}),
    },
    "skipped": {
        "json-logic": "rules language: no object construction (can only return values/lists of values)",
    },
}

# ─────────────────────────────────────────────────────────────────────────────
# 2. Filter + map (derived field)
# ─────────────────────────────────────────────────────────────────────────────

def s2_python(doc):
    return {"orders": [{"id": r["id"], "total": r["price"] * r["qty"]}
                       for r in doc["records"] if r["active"] and r["age"] >= 18]}


S2_JSON = {
    "op": "foreach", "in": "/records", "as": "r", "do": [
        {"op": "if",
         "cond": {"$and": [{"$ref": "&:/r/active"}, {"$gte": [{"$ref": "&:/r/age"}, 18]}]},
         "then": [{"/orders[]": {"id": {"$ref": "&:/r/id"},
                                 "total": {"$mul": [{"$ref": "&:/r/price"}, {"$ref": "&:/r/qty"}]}}}]}
    ],
}
S2_TEXT = """
foreach r in /records {
    if $(&:/r/active) and $(&:/r/age) >= 18 {
        /orders[] = {id: $(&:/r/id), total: $(&:/r/price) * $(&:/r/qty)}
    }
}
"""
# Alternative idiom without a per-record `if` step: one value expression.
S2_FILTER_MAP = ('/orders = map(filter($(/records), $(&:/r/active) and $(&:/r/age) >= 18, as: "r"), '
                 '{id: $(&:/r/id), total: $(&:/r/price) * $(&:/r/qty)}, as: "r")')
_S2_RULE = {"and": [{"var": "active"}, {">=": [{"var": "age"}, 18]}]}
_S2_TOTAL = {"*": [{"var": "price"}, {"var": "qty"}]}


def _s2_jsonlogic():
    def fn(doc):
        return {"orders": [{"id": r["id"], "total": json_logic.jsonLogic(_S2_TOTAL, r)}
                           for r in doc["records"] if json_logic.jsonLogic(_S2_RULE, r)]}
    return {}, fn


S2 = {
    "title": "Filter + map",
    "sizes": [10, 1000, 10000],
    "make": make_records,
    "python": s2_python,
    "tools": {
        "glom": glom_tool({"orders": ("records",
                                      Iter().filter(lambda r: r["active"] and r["age"] >= 18)
                                      .map({"id": "id", "total": lambda r: r["price"] * r["qty"]}).all())}),
        "jq": jq_tool("{orders: [.records[] | select(.active and .age >= 18) | {id, total: (.price * .qty)}]}"),
        "jsonata": jsonata_tool('{"orders": [records[active and age >= 18].{"id": id, "total": price * qty}]}'),
        "json-logic": _s2_jsonlogic,
        **jperm_variants(S2_JSON, S2_TEXT, extra=("j-perm async compiled",)),
        "j-perm filter/map compiled": compiled_jperm_on(ENGINE, S2_FILTER_MAP),
        "j-perm filter/map literal compiled": compiled_jperm_on(LITERAL_ENGINE, S2_FILTER_MAP),
    },
    "skipped": {
        "jmespath": "no arithmetic (the derived field price*qty needs a custom function)",
    },
    "notes": {
        "json-logic": "the rule and the derived value are JSON Logic; iteration and object "
                      "construction are a Python list comprehension",
        "glom": "glom specs embed Python lambdas for the condition and the arithmetic",
    },
}

# ─────────────────────────────────────────────────────────────────────────────
# 3. Aggregation (+ group-by count)
# ─────────────────────────────────────────────────────────────────────────────

def s3_python(doc):
    rs = doc["records"]
    by_city: dict = {}
    for r in rs:
        c = r["address"]["city"]
        by_city[c] = by_city.get(c, 0) + 1
    prices = [r["price"] for r in rs]
    return {"count": len(rs), "sum_price": sum(prices), "avg_price": sum(prices) / len(prices),
            "max_qty": max(r["qty"] for r in rs), "by_city": by_city}


S3_JSON = [
    {"/count": {"$len": {"$ref": "/records"}}},
    {"/sum_price": {"$sum": {"$map": {"in": {"$ref": "/records"}, "as": "r", "expr": {"$ref": "&:/r/price"}}}}},
    {"/avg_price": {"$avg": {"$map": {"in": {"$ref": "/records"}, "as": "r", "expr": {"$ref": "&:/r/price"}}}}},
    {"/max_qty": {"$max": {"$map": {"in": {"$ref": "/records"}, "as": "r", "expr": {"$ref": "&:/r/qty"}}}}},
    {"/by_city": {}},
    {"op": "foreach", "in": "/records", "as": "r", "do": [
        {"op": "set", "path": "/by_city/${&:/r/address/city}",
         "value": {"$add": [{"$ref": "@:/by_city/${&:/r/address/city}", "$default": 0}, 1]}}]},
]
# The text syntax has no computed target path (`/by_city/${…} = …` does not
# parse), so the group-by step stays a JSON step in a mixed text + JSON list.
S3_TEXT = ["""
/count = len($(/records))
/sum_price = sum(map($(/records), $(&:/r/price), as: "r"))
/avg_price = avg(map($(/records), $(&:/r/price), as: "r"))
/max_qty = max(map($(/records), $(&:/r/qty), as: "r"))
/by_city = {}
""", S3_JSON[5]]

S3 = {
    "title": "Aggregation + group-by",
    "sizes": [10, 1000, 10000],
    "make": make_records,
    "python": s3_python,
    "tools": {
        "glom": None,  # set below
        "jq": jq_tool("{count: (.records | length), sum_price: ([.records[].price] | add), "
                      "avg_price: ([.records[].price] | add / length), max_qty: ([.records[].qty] | max), "
                      "by_city: (.records | group_by(.address.city) "
                      "| map({key: .[0].address.city, value: length}) | from_entries)}"),
        "jsonata": jsonata_tool('{"count": $count(records), "sum_price": $sum(records.price), '
                                '"avg_price": $average(records.price), "max_qty": $max(records.qty), '
                                '"by_city": records{address.city: $count($)}}'),
        **jperm_variants(S3_JSON, S3_TEXT),
        "j-perm + jmespath plugin": compiled_jperm_on(JMES_ENGINE, [
            {"/count": "${?length(source.records)}"},
            {"/sum_price": "${?sum(source.records[].price)}"},
            {"/avg_price": "${?avg(source.records[].price)}"},
            {"/max_qty": "${?max(source.records[].qty)}"},
            S3_JSON[4], S3_JSON[5]]),
    },
    "skipped": {
        "jmespath": "no group-by (count/sum/avg/max alone are expressible)",
        "json-logic": "no group-by / object construction",
    },
    "notes": {
        "glom": "avg and max are Python callables inside the glom spec; group-by uses glom.Group",
        "j-perm + jmespath plugin": "count/sum/avg/max via ${? JMESPath}, group-by via foreach",
    },
}
S3["tools"]["glom"] = glom_tool({
    "count": ("records", Count()),
    "sum_price": ("records", ["price"], Sum()),
    "avg_price": ("records", ["price"], lambda ps: sum(ps) / len(ps)),
    "max_qty": ("records", ["qty"], max),
    "by_city": ("records", Group({T["address"]["city"]: Count()})),
})

# ─────────────────────────────────────────────────────────────────────────────
# 4. Deep restructuring of nested documents
# ─────────────────────────────────────────────────────────────────────────────

def s4_python(doc):
    out = []
    for d in doc["orders"]:
        o = d["order"]
        c = o["customer"]
        out.append({
            "id": o["id"],
            "customer": {"name": c["profile"]["name"]["first"] + " " + c["profile"]["name"]["last"],
                         "email": c["profile"]["email"], "tier": c["tier"]},
            "ship_to": {"city": o["shipping"]["address"]["city"],
                        "country": o["shipping"]["address"]["country"],
                        "method": o["shipping"]["method"]},
            "items": [{"sku": ln["product"]["sku"], "qty": ln["quantity"]} for ln in o["lines"]],
            "trace": d["meta"]["trace"]["id"],
        })
    return {"orders": out}


S4_JSON = {
    "op": "foreach", "in": "/orders", "as": "d", "do": [
        {"/orders[]": {
            "id": {"$ref": "&:/d/order/id"},
            "customer": {
                "name": "${&:/d/order/customer/profile/name/first} ${&:/d/order/customer/profile/name/last}",
                "email": {"$ref": "&:/d/order/customer/profile/email"},
                "tier": {"$ref": "&:/d/order/customer/tier"}},
            "ship_to": {"city": {"$ref": "&:/d/order/shipping/address/city"},
                        "country": {"$ref": "&:/d/order/shipping/address/country"},
                        "method": {"$ref": "&:/d/order/shipping/method"}},
            "items": {"$map": {"in": {"$ref": "&:/d/order/lines"}, "as": "ln",
                               "expr": {"sku": {"$ref": "&:/ln/product/sku"},
                                        "qty": {"$ref": "&:/ln/quantity"}}}},
            "trace": {"$ref": "&:/d/meta/trace/id"},
        }}
    ],
}
S4_TEXT = """
foreach d in /orders {
    /orders[] = {
        id: $(&:/d/order/id),
        customer: {
            name: "${&:/d/order/customer/profile/name/first} ${&:/d/order/customer/profile/name/last}",
            email: $(&:/d/order/customer/profile/email),
            tier: $(&:/d/order/customer/tier)
        },
        ship_to: {
            city: $(&:/d/order/shipping/address/city),
            country: $(&:/d/order/shipping/address/country),
            method: $(&:/d/order/shipping/method)
        },
        items: map($(&:/d/order/lines), {sku: $(&:/ln/product/sku), qty: $(&:/ln/quantity)}, as: "ln"),
        trace: $(&:/d/meta/trace/id)
    }
}
"""

S4_JMESPATH = (
    "{orders: orders[].{id: order.id, "
    "customer: {name: join(' ', [order.customer.profile.name.first, order.customer.profile.name.last]), "
    "email: order.customer.profile.email, tier: order.customer.tier}, "
    "ship_to: {city: order.shipping.address.city, country: order.shipping.address.country, "
    "method: order.shipping.method}, "
    "items: order.lines[].{sku: product.sku, qty: quantity}, trace: meta.trace.id}}")
S4_JQ = (
    "{orders: [.orders[] | {id: .order.id, "
    "customer: {name: (.order.customer.profile.name.first + \" \" + .order.customer.profile.name.last), "
    "email: .order.customer.profile.email, tier: .order.customer.tier}, "
    "ship_to: {city: .order.shipping.address.city, country: .order.shipping.address.country, "
    "method: .order.shipping.method}, "
    "items: [.order.lines[] | {sku: .product.sku, qty: .quantity}], trace: .meta.trace.id}]}")
S4_JSONATA = (
    '{"orders": [orders.{"id": order.id, '
    '"customer": {"name": order.customer.profile.name.first & " " & order.customer.profile.name.last, '
    '"email": order.customer.profile.email, "tier": order.customer.tier}, '
    '"ship_to": {"city": order.shipping.address.city, "country": order.shipping.address.country, '
    '"method": order.shipping.method}, '
    '"items": [order.lines.{"sku": product.sku, "qty": quantity}], "trace": meta.trace.id}]}')

S4 = {
    "title": "Deep restructuring",
    "sizes": [10, 1000, 10000],
    "make": make_orders,
    "python": s4_python,
    "tools": {
        "jmespath": jmespath_tool(S4_JMESPATH),
        "glom": glom_tool({"orders": ("orders", [{
            "id": "order.id",
            "customer": {"name": lambda d: (d["order"]["customer"]["profile"]["name"]["first"] + " "
                                            + d["order"]["customer"]["profile"]["name"]["last"]),
                         "email": "order.customer.profile.email", "tier": "order.customer.tier"},
            "ship_to": {"city": "order.shipping.address.city", "country": "order.shipping.address.country",
                        "method": "order.shipping.method"},
            "items": ("order.lines", [{"sku": "product.sku", "qty": "quantity"}]),
            "trace": "meta.trace.id"}])}),
        "jq": jq_tool(S4_JQ),
        "jsonata": jsonata_tool(S4_JSONATA),
        **jperm_variants(S4_JSON, S4_TEXT),
    },
    "skipped": {
        "json-logic": "rules language: no object construction",
    },
}

# ─────────────────────────────────────────────────────────────────────────────
# 5. Conditional string templating
# ─────────────────────────────────────────────────────────────────────────────

def s5_python(doc):
    return {"labels": [f"{r['first']} {r['last']} ({'adult' if r['age'] >= 18 else 'minor'}, "
                       f"{r['address']['city']})" for r in doc["records"]]}


# The natural j-perm form: a ternary inside string concatenation.
S5_JSON = {
    "op": "foreach", "in": "/records", "as": "r", "do": [
        {"/labels[]": {"$add": [
            "${&:/r/first} ${&:/r/last} (",
            {"$if": {"$gte": [{"$ref": "&:/r/age"}, 18]}, "$then": "adult", "$else": "minor"},
            ", ${&:/r/address/city})"]}}
    ],
}
S5_TEXT = """
foreach r in /records {
    /labels[] = "${&:/r/first} ${&:/r/last} (" + ($(&:/r/age) >= 18 ? "adult" : "minor") + ", ${&:/r/address/city})"
}
"""

S5 = {
    "title": "Conditional templating",
    "sizes": [10, 1000, 10000],
    "make": make_records,
    "python": s5_python,
    "tools": {
        "jmespath": jmespath_tool(
            "{labels: records[].join('', [first, ' ', last, ' (', "
            "(age >= `18` && 'adult' || 'minor'), ', ', address.city, ')'])}"),
        "glom": glom_tool({"labels": ("records", [
            lambda r: f"{r['first']} {r['last']} ({'adult' if r['age'] >= 18 else 'minor'}, "
                      f"{r['address']['city']})"])}),
        "jq": jq_tool('{labels: [.records[] | "\\(.first) \\(.last) '
                      '(\\(if .age >= 18 then "adult" else "minor" end), \\(.address.city))"]}'),
        "jsonata": jsonata_tool('{"labels": [records.(first & " " & last & " (" & '
                                '(age >= 18 ? "adult" : "minor") & ", " & address.city & ")")]}'),
        "json-logic": lambda: ({}, (lambda rule: lambda doc: {"labels": json_logic.jsonLogic(rule, doc)})(
            {"map": [{"var": "records"}, {"cat": [
                {"var": "first"}, " ", {"var": "last"}, " (",
                {"if": [{">=": [{"var": "age"}, 18]}, "adult", "minor"]}, ", ",
                {"var": "address.city"}, ")"]}]})),
        **jperm_variants(S5_JSON, S5_TEXT),
    },
    "skipped": {},
    "notes": {
        "jmespath": "no conditional expression: uses the `cond && a || b` idiom",
        "glom": "the whole label is a Python lambda (glom has no string templating)",
        "json-logic": "list result wrapped into {labels: ...} in Python",
    },
}

# ─────────────────────────────────────────────────────────────────────────────
# 6. Tiny document, many calls (per-call overhead)
# ─────────────────────────────────────────────────────────────────────────────

def s6_python(r):
    return {"id": r["id"], "name": {"first": r["first"], "last": r["last"]},
            "city": r["address"]["city"], "status": "adult" if r["age"] >= 18 else "minor"}


S6_JSON = [
    {"/id": {"$ref": "/id"}},
    {"/name": {"first": {"$ref": "/first"}, "last": {"$ref": "/last"}}},
    {"/city": {"$ref": "/address/city"}},
    {"/status": {"$if": {"$gte": [{"$ref": "/age"}, 18]}, "$then": "adult", "$else": "minor"}},
]
S6_TEXT = """
/id = $(/id)
/name = {first: $(/first), last: $(/last)}
/city = $(/address/city)
/status = $(/age) >= 18 ? "adult" : "minor"
"""

S6 = {
    "title": "Tiny document (per-call overhead)",
    "sizes": [1],
    "make": make_single,
    "python": s6_python,
    "tools": {
        "jmespath": jmespath_tool("{id: id, name: {first: first, last: last}, city: address.city, "
                                  "status: (age >= `18` && 'adult' || 'minor')}"),
        "glom": glom_tool({"id": "id", "name": {"first": "first", "last": "last"}, "city": "address.city",
                           "status": lambda r: "adult" if r["age"] >= 18 else "minor"}),
        "jq": jq_tool('{id, name: {first, last}, city: .address.city, '
                      'status: (if .age >= 18 then "adult" else "minor" end)}'),
        "jsonata": jsonata_tool('{"id": id, "name": {"first": first, "last": last}, "city": address.city, '
                                '"status": age >= 18 ? "adult" : "minor"}'),
        **jperm_variants(S6_JSON, S6_TEXT, extra=("j-perm sandbox compiled", "j-perm async compiled")),
    },
    "skipped": {
        "json-logic": "rules language: no object construction",
    },
}

SCENARIOS = {"projection": S1, "filter_map": S2, "aggregation": S3,
             "restructure": S4, "templating": S5, "tiny": S6}
