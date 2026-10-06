# SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
# SPDX-License-Identifier: MIT
"""Joins each message on the source topic to its outcome, and fans events out to the page.

A message is identified by its (partition, offset) on the source topic; the
pipeline stamps both kinds of output with that position. The three topics are
read independently, so an outcome may arrive before its input.
"""
import json
import queue
import threading
from collections import OrderedDict

from .describe import summary, violations

RECENT = 20


class Correlator:
    def __init__(self):
        self._lock = threading.Lock()
        self._sent = set()
        self._messages = OrderedDict()  # key -> {"input": event|None, "outcome": event|None}
        self._subscribers = []

    def mark_sent(self, partition: int, offset: int):
        with self._lock:
            self._sent.add(_key(partition, offset))

    def on_input(self, partition: int, offset: int, payload: bytes, ts: float, from_demo: bool = False) -> dict:
        """from_demo: the record carries the console's origin header (the delivery
        report that feeds mark_sent may arrive after the consumer reads the record)."""
        key = _key(partition, offset)
        with self._lock:
            origin = "demo" if from_demo or key in self._sent else "external"
        event = {"type": "input", "key": key, "origin": origin,
                 "payload": payload.decode("utf-8", errors="replace"), "ts": ts}
        return self._record(key, "input", event)

    def on_published(self, partition: int, offset: int, value: bytes, headers: dict) -> dict:
        text = value.decode("utf-8", errors="replace")
        event = {"type": "outcome", "key": _key(partition, offset), "outcome": "published",
                 "stage": None, "summary": summary(json.loads(text)),
                 "details": {"headers": headers, "jsonld": text}}
        return self._record(event["key"], "outcome", event)

    def on_quarantined(self, partition: int, offset: int, envelope: dict, headers: dict) -> dict:
        event = {"type": "outcome", "key": _key(partition, offset), "outcome": "quarantined",
                 "stage": envelope.get("failureStage"), "violations": violations(envelope),
                 "details": {"headers": headers, "report": envelope.get("validationReport", ""),
                             "reason": envelope.get("failureReason", "")}}
        return self._record(event["key"], "outcome", event)

    def recent(self) -> list[dict]:
        with self._lock:
            return [dict(entry) for entry in self._messages.values() if entry["input"] or entry["outcome"]]

    def clear(self):
        """Forget all messages (e.g. after the pre-demo smoke test); pages reset their timeline."""
        with self._lock:
            self._messages.clear()
            self._sent.clear()
            subscribers = list(self._subscribers)
        for q in subscribers:
            _offer(q, {"type": "clear"})

    def subscribe(self, sink=None):
        """Registers a sink (anything with put_nowait) for every event; a new queue if none."""
        q = sink if sink is not None else queue.Queue(maxsize=1000)
        with self._lock:
            self._subscribers.append(q)
        return q

    def unsubscribe(self, q: queue.Queue):
        with self._lock:
            if q in self._subscribers:
                self._subscribers.remove(q)

    def _record(self, key: str, kind: str, event: dict) -> dict:
        with self._lock:
            entry = self._messages.pop(key, {"input": None, "outcome": None})
            entry[kind] = event
            self._messages[key] = entry
            while len(self._messages) > RECENT:
                self._messages.popitem(last=False)
            subscribers = list(self._subscribers)
        for q in subscribers:
            _offer(q, event)
        return event


def _offer(q, event: dict):
    try:
        q.put_nowait(event)
    except Exception:  # a full queue or a closed page must not block the bus
        pass


def _key(partition: int, offset: int) -> str:
    return f"{partition}-{offset}"
