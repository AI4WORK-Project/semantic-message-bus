# SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
# SPDX-License-Identifier: MIT
"""Plain-language descriptions, checked against output captured from the real pipeline."""
import json
from pathlib import Path

from app.describe import break_hints, entity_words, summary, violations

FIXTURES = Path(__file__).parent / "fixtures"
PRESETS = Path(__file__).parent.parent / "presets"
D = "https://data.ai4work.eu/"


def load(name):
    return json.loads((FIXTURES / name).read_text())


def test_entity_words():
    assert entity_words(D + "drawer/4") == "Drawer 4"
    assert entity_words(D + "fillingtask/105") == "Order 105"
    assert entity_words(D + "order/105") == "Order 105"
    assert entity_words(D + "boxtype/A") == "Box type A"
    assert entity_words(D + "replenishtask/17/drawer-1") == "Replenishment of drawer 1 at order 17"
    assert entity_words(D + "operator/0") == "Operator 0"
    assert entity_words(D + "something/else") == "else"


def test_violations_of_invalid_schedule_are_distinct_and_named():
    found = violations(load("dlq-invalid-schedule.json"))
    assert len(found) == 4  # sh:equals reports the replenishment twice; shown once
    assert {"entity": "Drawer 3",
            "message": "An enabled drawer must be assigned a box type (every enabled drawer needs an entry "
                       "in drawer_box_mapping)."} in found
    assert [v["entity"] for v in found].count("Replenishment of drawer 1 at order 17") == 1
    assert any(v["entity"] == "Order 16" for v in found)
    assert any(v["entity"] == "Drawer 4" for v in found)


def test_violations_of_infeasible_drawers():
    found = violations(load("dlq-infeasible-drawers.json"))
    assert {v["entity"] for v in found} == {"Drawer 3", "Drawer 4", "Order 17", "Box type F"}


def test_mapping_failure_is_one_sentence():
    found = violations(load("dlq-not-json.json"))
    assert len(found) == 1
    assert found[0]["entity"] == "Message"
    assert found[0]["message"].endswith(".")
    assert "\n" not in found[0]["message"]


def test_summary_of_planned_schedule():
    s = summary(json.loads((FIXTURES / "semantic-planned.jsonld").read_text()))
    assert s["counts"] == {"orders": 10, "operators": 2, "drawers_in_use": 3, "replenishments": 2}
    assert len(s["facts"]) == 5
    assert "Order 101 → operator 0, box A" in s["facts"]
    assert "Drawer 1 holds box A" in s["facts"]
    assert any(f.startswith("Replenish drawer") for f in s["facts"])


def test_break_hints_come_from_the_schedule():
    hints = break_hints((PRESETS / "pre-planned.json").read_text())
    assert hints
    assert any("Drawer 3 holds box B" in h for h in hints)


def test_break_hints_on_non_schedules_are_empty():
    assert break_hints("{}") == []
    assert break_hints("not json") == []
    assert break_hints("[1, 2]") == []


def test_json_that_is_not_a_schedule_is_explained_plainly():
    envelope = {"failureStage": "mapping",
                "failureReason": "RML mapping fbk-solution.rml.ttl produced no statements for this record"}
    assert violations(envelope) == [{"entity": "Message",
                                     "message": "The message is JSON but not a schedule, so nothing in it could be "
                                                "mapped to the ontology."}]


def test_break_hints_survive_odd_but_valid_json():
    odd = break_hints('{"drawers": [1, 2], "drawer_box_mapping": [{"box": "A"}], '
                      '"operator_order_lists": [{"orders": [7]}, {"orders": ["x"]}]}')
    assert isinstance(odd, list)
    assert break_hints("null") == []
    assert break_hints('{"drawers": {"lower_level": "x"}, "boxes": "y", "drawer_box_mapping": "z"}') == []
