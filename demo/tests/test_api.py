# SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
# SPDX-License-Identifier: MIT
import json
from pathlib import Path

import httpx
from fastapi.testclient import TestClient

from app.correlator import Correlator
from app.main import create_app

ROOT = Path(__file__).parent.parent
PRESETS = ROOT / "presets"
FIXTURES = ROOT.parent / "artefacts" / "tests" / "manufacturing"


class FakeBus:
    def __init__(self):
        self.sent = []

    def send(self, data: bytes):
        self.sent.append(data)
        return 1, len(self.sent) - 1


def app_with(planner_handler, bus=None):
    bus = bus or FakeBus()
    client = httpx.AsyncClient(transport=httpx.MockTransport(planner_handler))
    app = create_app(bus=bus, correlator=Correlator(), planner_url="http://planner:5000",
                     pipeline_url="http://pipeline:8080", presets_dir=PRESETS, fixtures_dir=FIXTURES,
                     http=client)
    return TestClient(app), bus


def no_planner(request):
    raise httpx.ConnectError("down")


def test_send_returns_the_position_on_the_source_topic():
    client, bus = app_with(no_planner)
    response = client.post("/api/send", content=b"this is not json")
    assert response.status_code == 200
    assert response.json() == {"key": "1-0", "partition": 1, "offset": 0}
    assert bus.sent == [b"this is not json"]


def test_presets_include_the_safety_nets():
    client, _ = app_with(no_planner)
    ids = [p["id"] for p in client.get("/api/presets").json()]
    assert ids == ["pre-planned", "broken", "corrected", "not-json"]


def test_plan_sends_the_planners_output():
    solution = (PRESETS / "pre-planned.json").read_text()

    def planner(request):
        assert request.url.path == "/schedule" and request.url.params["time_limit"] == "10"
        assert json.loads(request.content)["operators"] == 2
        return httpx.Response(200, text=solution)

    client, bus = app_with(planner)
    body = client.post("/api/plan").json()
    assert body["key"] == "1-0"
    assert json.loads(bus.sent[0]) == json.loads(solution)
    assert json.loads(body["payload"]) == json.loads(solution)


def test_plan_failure_is_reported_not_sent():
    client, bus = app_with(lambda r: httpx.Response(400, json={"message": "No solution has been found"}))
    response = client.post("/api/plan")
    assert response.status_code == 502
    assert "No solution" in response.json()["detail"]
    assert bus.sent == []


def test_planner_down_is_reported():
    client, _ = app_with(no_planner)
    response = client.post("/api/plan")
    assert response.status_code == 502


def test_hints_for_the_editor():
    client, _ = app_with(no_planner)
    hints = client.post("/api/hints", content=(PRESETS / "pre-planned.json").read_bytes()).json()
    assert hints and all(isinstance(h, str) for h in hints)
    assert client.post("/api/hints", content=b"oops").json() == []


def test_page_is_served():
    client, _ = app_with(no_planner)
    assert "Human-aware Task Planning" in client.get("/").text


def test_readiness_waits_for_the_bus():
    bus = FakeBus()
    bus.ready = False
    client, _ = app_with(no_planner, bus)
    assert client.get("/api/ready").status_code == 503
    bus.ready = True
    assert client.get("/api/ready").status_code == 200


def test_clear_empties_the_timeline():
    client, _ = app_with(no_planner)
    assert client.post("/api/clear").status_code == 200


def test_hints_never_fail():
    client, _ = app_with(no_planner)
    response = client.post("/api/hints", content=b'{"drawers": [1], "drawer_box_mapping": [{"box": "A"}]}')
    assert response.status_code == 200 and isinstance(response.json(), list)
