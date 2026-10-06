# SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
# SPDX-License-Identifier: MIT
"""Turn the semantic bus's outputs into plain language for a non-technical audience.

Pure functions only: published JSON-LD -> summary, dead-letter envelope ->
violations, schedule JSON -> ideas for breaking it on stage.
"""
import json
import re

from rdflib import Graph, Namespace

SH = Namespace("http://www.w3.org/ns/shacl#")
DATA = "https://data.ai4work.eu/"

_WORDS = [
    (re.compile(r"replenishtask/([^/]+)/drawer-([^/]+)$"), "Replenishment of drawer {1} at order {0}"),
    (re.compile(r"(?:fillingtask|order)/([^/]+)$"), "Order {0}"),
    (re.compile(r"drawer/([^/]+)$"), "Drawer {0}"),
    (re.compile(r"boxtype/([^/]+)$"), "Box type {0}"),
    (re.compile(r"operator/([^/]+)$"), "Operator {0}"),
]


def entity_words(iri: str) -> str:
    """An individual's IRI (full, or compact with the d: prefix) as words."""
    local = iri.removeprefix(DATA).removeprefix("d:")
    for pattern, words in _WORDS:
        match = pattern.search(local)
        if match:
            return words.format(*match.groups())
    return local.rstrip("/").rsplit("/", 1)[-1]


def violations(envelope: dict) -> list[dict]:
    """The distinct problems a dead-letter envelope reports, as {entity, message}."""
    if envelope.get("failureStage") != "validation" or not envelope.get("validationReport"):
        return [{"entity": "Message", "message": _mapping_reason(envelope.get("failureReason", ""))}]
    report = Graph().parse(data=envelope["validationReport"], format="turtle")
    found = set()
    for result in report.objects(None, SH.result):
        focus = report.value(result, SH.focusNode)
        message = report.value(result, SH.resultMessage)
        found.add((entity_words(str(focus)) if focus is not None else "Message",
                   str(message) if message is not None else "Constraint violated."))
    return [{"entity": e, "message": m} for e, m in sorted(found)]


def _mapping_reason(reason: str) -> str:
    if "JsonParseException" in reason or "JsonEOFException" in reason:
        return "The message is not valid JSON, so it cannot be mapped to the ontology."
    if "produced no statements" in reason:
        return "The message is JSON but not a schedule, so nothing in it could be mapped to the ontology."
    first = reason.strip().splitlines()[0] if reason.strip() else "The message could not be mapped"
    return first if first.endswith(".") else first + "."


def summary(jsonld: dict) -> dict:
    """Counts and up to five readable facts from a published schedule."""
    nodes = {n["@id"]: n for n in jsonld.get("@graph", []) if "@id" in n}

    def typed(name):
        return [n for n in nodes.values() if name in _types(n)]

    def ref(node, prop):
        value = node.get(prop)
        return value.get("@id") if isinstance(value, dict) else None

    def short(iri):
        return entity_words(iri).split(" ")[-1] if iri else "?"

    orders = typed("msws:PackagingOrder")
    drawers_in_use = [d for d in typed("msws:Drawer") if ref(d, "msws:holdsBoxType")]
    replenishments = typed("msws:ReplenishTask")
    counts = {
        "orders": len(orders),
        "operators": len(typed("msws:FillOperator")),
        "drawers_in_use": len(drawers_in_use),
        "replenishments": len(replenishments),
    }

    facts = []
    for task in sorted(typed("msws:FillingTask"), key=lambda n: _sort_key(n["@id"]))[:2]:
        order = nodes.get(ref(task, "msws:fillsOrder"), {})
        facts.append(f"{entity_words(task['@id'])} → operator {short(ref(task, 'sws:assignedTo'))}, "
                     f"box {short(ref(order, 'msws:hasPackagingBox'))}")
    for drawer in sorted(drawers_in_use, key=lambda n: _sort_key(n["@id"]))[:2]:
        facts.append(f"{entity_words(drawer['@id'])} holds box {short(ref(drawer, 'msws:holdsBoxType'))}")
    for task in sorted(replenishments, key=lambda n: _sort_key(n["@id"]))[:1]:
        order = entity_words(task["@id"]).rsplit(" ", 1)[-1]
        facts.append(f"Replenish drawer {short(ref(task, 'msws:replenishesDrawer'))} with box "
                     f"{short(ref(task, 'msws:replenishWith'))} at order {order}")
    return {"counts": counts, "facts": facts[:5]}


def _types(node) -> list:
    types = node.get("@type", [])
    return types if isinstance(types, list) else [types]


def _sort_key(iri: str):
    return [int(p) if p.isdigit() else p for p in re.split(r"(\d+)", iri)]


def break_hints(payload_text: str) -> list[str]:
    """Edits the presenter can make to the schedule in the editor, each breaking one rule.

    Never raises: the editor sends whatever the presenter has typed so far."""
    try:
        schedule = json.loads(payload_text)
        return _hints(schedule) if isinstance(schedule, dict) else []
    except Exception:  # half-edited or unusual JSON: no hints rather than an error
        return []


def _hints(schedule: dict) -> list[str]:
    hints = []
    mapping = [m for m in schedule.get("drawer_box_mapping", []) if isinstance(m, dict)]
    drawers = {d.get("drawer"): d for level in (schedule.get("drawers") or {}).values()
               if isinstance(level, list) for d in level if isinstance(d, dict)}
    sizes = {b.get("box"): b.get("size") for b in schedule.get("boxes", []) if isinstance(b, dict)}

    if mapping:
        first = mapping[-1]
        hints.append(f"Drawer {first['drawer']} holds box {first['box']}: set drawer {first['drawer']} "
                     f'to "enabled": false (a disabled drawer cannot hold a box).')
    rank = {"S": 0, "M": 1, "L": 2}
    large = next((b for b, s in sizes.items() if s == "L"), None)
    small_drawer = next((m for m in mapping
                         if rank.get(drawers.get(m["drawer"], {}).get("size"), 2) < 2), None)
    if large and small_drawer:
        size = drawers[small_drawer["drawer"]]["size"]
        hints.append(f'Drawer {small_drawer["drawer"]} is size {size}: change its box to "{large}" '
                     f"(size L does not fit).")
    disabled = next((d for d in drawers.values() if d.get("enabled") is False), None)
    if disabled:
        hints.append(f'Drawer {disabled["drawer"]} is disabled: set it to "enabled": true without giving '
                     f"it a box (an enabled drawer needs one).")
    lists = [o for o in schedule.get("operator_order_lists", []) if isinstance(o, dict) and o.get("orders")]
    if len(lists) >= 2:
        order = lists[0]["orders"][0]
        hints.append(f'Copy order {order.get("id")} into operator {lists[1].get("operator")}\'s list '
                     f"(an order goes to exactly one operator).")
    return hints
