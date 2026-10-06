# SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
# SPDX-License-Identifier: MIT
import json
from pathlib import Path

from app.correlator import Correlator

FIXTURES = Path(__file__).parent / "fixtures"
PLANNED = (FIXTURES / "semantic-planned.jsonld").read_bytes()
INVALID = json.loads((FIXTURES / "dlq-invalid-schedule.json").read_text())


def test_a_message_the_demo_sent_is_labelled_demo():
    c = Correlator()
    c.mark_sent(2, 7)
    assert c.on_input(2, 7, b"{}", 1.0)["origin"] == "demo"


def test_the_origin_header_marks_a_demo_message_before_its_delivery_report():
    assert Correlator().on_input(2, 8, b"{}", 1.0, from_demo=True)["origin"] == "demo"


def test_any_other_message_is_external():
    c = Correlator()
    event = c.on_input(0, 3, b'{"a": 1}', 1.0)
    assert event == {"type": "input", "key": "0-3", "origin": "external", "payload": '{"a": 1}', "ts": 1.0}


def test_text_that_is_not_json_is_kept_as_text():
    assert Correlator().on_input(1, 1, b"this is not json", 1.0)["payload"] == "this is not json"


def test_published_outcome_carries_a_summary():
    event = Correlator().on_published(2, 2, PLANNED, {"ai4work.shapes.version": "0.4.0"})
    assert event["type"] == "outcome" and event["outcome"] == "published" and event["key"] == "2-2"
    assert event["summary"]["counts"]["orders"] == 10
    assert event["details"]["headers"] == {"ai4work.shapes.version": "0.4.0"}
    assert json.loads(event["details"]["jsonld"])["@graph"]


def test_quarantined_outcome_carries_violations_and_stage():
    event = Correlator().on_quarantined(2, 3, INVALID, {})
    assert event["outcome"] == "quarantined" and event["stage"] == "validation"
    assert len(event["violations"]) == 4
    assert "sh:ValidationReport" in event["details"]["report"]


def test_outcome_before_input_still_pairs_up_in_recent():
    c = Correlator()
    c.on_published(1, 5, PLANNED, {})
    c.on_input(1, 5, b"{}", 2.0)
    [entry] = c.recent()
    assert entry["input"]["key"] == "1-5" and entry["outcome"]["outcome"] == "published"


def test_recent_keeps_the_last_20_without_duplicates():
    c = Correlator()
    for offset in range(25):
        c.on_input(0, offset, b"{}", float(offset))
        c.on_input(0, offset, b"{}", float(offset))
    keys = [e["input"]["key"] for e in c.recent()]
    assert len(keys) == 20 and len(set(keys)) == 20 and keys[0] == "0-5" and keys[-1] == "0-24"


def test_every_event_reaches_every_subscriber():
    c = Correlator()
    a, b = c.subscribe(), c.subscribe()
    c.on_input(0, 0, b"{}", 1.0)
    assert a.get_nowait()["key"] == "0-0" and b.get_nowait()["key"] == "0-0"
    c.unsubscribe(a)
    c.on_input(0, 1, b"{}", 1.0)
    assert a.empty() and b.get_nowait()["key"] == "0-1"


def test_clear_forgets_messages_and_tells_subscribers():
    c = Correlator()
    q = c.subscribe()
    c.on_input(0, 0, b"{}", 1.0)
    q.get_nowait()
    c.clear()
    assert c.recent() == []
    assert q.get_nowait() == {"type": "clear"}
