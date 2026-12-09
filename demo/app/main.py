# SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
# SPDX-License-Identifier: MIT
"""Demo console: the page and its API (spec docs/superpowers/specs/2026-10-06-demo-console-design.md)."""
import asyncio
import json
import os
from pathlib import Path

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, StreamingResponse

from .correlator import Correlator
from .describe import break_hints

STATIC = Path(__file__).parent.parent / "static"
PLAN_TIME_LIMIT = 10  # seconds the solver may search; the small instance is optimal in ~0.2 s
PLAN_TIMEOUT = 15.0


def create_app(*, bus, correlator: Correlator, planner_url: str, pipeline_url: str,
               presets_dir: Path, fixtures_dir: Path, http: httpx.AsyncClient | None = None) -> FastAPI:
    app = FastAPI(title="AI4Work semantic bus — demo console")
    http = http or httpx.AsyncClient()
    instance = (presets_dir / "htp-instance.json").read_bytes()
    presets = [
        {"id": "pre-planned", "label": "Pre-planned schedule",
         "description": "Stored output of Human-aware Task Planning (fallback if planning fails)",
         "payload": (presets_dir / "pre-planned.json").read_text()},
        {"id": "broken", "label": "Broken schedule",
         "description": "Planning errors: disabled drawer with a box, order assigned twice, wrong replenishment",
         "payload": (fixtures_dir / "invalid-schedule.json").read_text()},
        {"id": "corrected", "label": "Corrected schedule",
         "description": "The broken schedule with its errors fixed",
         "payload": (fixtures_dir / "valid-schedule.json").read_text()},
        {"id": "not-json", "label": "Not even JSON",
         "description": "Text that is not a schedule at all",
         "payload": "this is not a schedule"},
    ]

    def send(data: bytes) -> dict:
        try:
            partition, offset = bus.send(data)
        except Exception as e:
            raise HTTPException(503, f"Could not send to Kafka: {e}") from e
        return {"key": f"{partition}-{offset}", "partition": partition, "offset": offset}

    @app.get("/")
    def page():
        return FileResponse(STATIC / "index.html")

    @app.get("/api/presets")
    def get_presets():
        return presets

    @app.post("/api/send")
    async def post_send(request: Request):
        return await asyncio.to_thread(send, await request.body())

    @app.post("/api/plan")
    async def post_plan():
        try:
            response = await http.post(f"{planner_url}/schedule", params={"time_limit": PLAN_TIME_LIMIT},
                                       content=instance, headers={"Content-Type": "application/json"},
                                       timeout=PLAN_TIMEOUT)
        except httpx.HTTPError as e:
            raise HTTPException(502, f"Human-aware Task Planning is not reachable ({type(e).__name__})") from e
        if response.status_code != 200:
            try:
                message = response.json().get("message", response.text)
            except ValueError:
                message = response.text
            raise HTTPException(502, f"Planning failed: {message}")
        sent = await asyncio.to_thread(send, response.content)
        return {**sent, "payload": json.dumps(response.json(), indent=2)}

    @app.post("/api/hints")
    async def post_hints(request: Request):
        return break_hints((await request.body()).decode("utf-8", errors="replace"))

    @app.get("/api/ready")
    def get_ready():
        # The console only shows what it has subscribed to: not ready before the
        # consumer has its partitions, or the first message sent would be missed.
        if not getattr(bus, "ready", True):
            raise HTTPException(503, "waiting for Kafka partition assignment")
        return {"ready": True}

    @app.post("/api/clear")
    def post_clear():
        correlator.clear()
        return {"cleared": True}

    @app.get("/api/status")
    async def get_status():
        async def up(url):
            try:
                return (await http.get(url, timeout=2.0)).status_code < 500
            except httpx.HTTPError:
                return False
        pipeline, planner = await asyncio.gather(up(f"{pipeline_url}/readyz"),
                                                 up(f"{planner_url}/last_schedule_gantt"))
        return {"pipeline": pipeline, "planner": planner, "bus": bool(getattr(bus, "ready", True))}

    @app.get("/api/events")
    async def get_events(request: Request):
        sink = _LoopSink(asyncio.get_running_loop())
        correlator.subscribe(sink)

        async def stream():
            try:
                for entry in correlator.recent():
                    for event in (entry["input"], entry["outcome"]):
                        if event:
                            yield _sse(event)
                while not await request.is_disconnected():
                    try:
                        yield _sse(await asyncio.wait_for(sink.queue.get(), 15))
                    except asyncio.TimeoutError:
                        yield ": keep-alive\n\n"
            finally:
                correlator.unsubscribe(sink)

        return StreamingResponse(stream(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    return app


class _LoopSink:
    """Hands events from the Kafka thread to one page's asyncio queue, without a thread per page."""

    def __init__(self, loop: asyncio.AbstractEventLoop):
        self.loop, self.queue = loop, asyncio.Queue(maxsize=1000)

    def put_nowait(self, event: dict):
        self.loop.call_soon_threadsafe(self._put, event)

    def _put(self, event: dict):
        if not self.queue.full():
            self.queue.put_nowait(event)


def _sse(event: dict) -> str:
    return f"data: {json.dumps(event)}\n\n"


def from_environment() -> FastAPI:
    from .bus import Bus, security_from_env

    correlator = Correlator()
    bus = Bus(os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"), correlator, security_from_env(os.environ))
    bus.start()
    root = Path(__file__).parent.parent
    return create_app(bus=bus, correlator=correlator,
                      planner_url=os.environ.get("PLANNER_URL", "http://htp-planner:5000"),
                      pipeline_url=os.environ.get("SEMBUS_PIPELINE_URL", "http://semantic-bus:8080"),
                      presets_dir=Path(os.environ.get("PRESETS_DIR", root / "presets")),
                      fixtures_dir=Path(os.environ.get("FIXTURES_DIR", root / "fixtures")))
