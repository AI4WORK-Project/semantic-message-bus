# SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
# SPDX-License-Identifier: MIT
"""Kafka side of the demo: sends to the source topic, and reads the source,
semantic and dead-letter topics into the correlator."""
import json
import logging
import threading
import time
import uuid

from confluent_kafka import Consumer, KafkaException, Producer

from .correlator import Correlator

SOURCE = "mfg.schedule.output"
SEMANTIC = "mfg.schedule.output.semantic"
DEAD_LETTER = "semantic.dead-letter"
ORIGIN_HEADER = "demo.origin"

log = logging.getLogger("sembus-demo.bus")

# Optional Kafka login (e.g. SASL_PLAINTEXT + SCRAM-SHA-512).
_SECURITY_ENV = {
    "KAFKA_SECURITY_PROTOCOL": "security.protocol",
    "KAFKA_SASL_MECHANISM": "sasl.mechanism",
    "KAFKA_SASL_USERNAME": "sasl.username",
    "KAFKA_SASL_PASSWORD": "sasl.password",
}


def security_from_env(env) -> dict:
    """The Kafka client settings for logging in, from those variables that are set."""
    return {key: env[name] for name, key in _SECURITY_ENV.items() if env.get(name)}


class Bus:
    def __init__(self, bootstrap: str, correlator: Correlator, security: dict | None = None):
        self._client = {"bootstrap.servers": bootstrap, **(security or {})}
        self._correlator = correlator
        self._producer = Producer({**self._client, "message.max.bytes": 1_000_000})
        self._stop = threading.Event()
        self._assigned = threading.Event()

    @property
    def ready(self) -> bool:
        """True once the consumer holds its partitions (only then is nothing missed)."""
        return self._assigned.is_set()

    def send(self, data: bytes) -> tuple[int, int]:
        """Sends one record to the source topic and returns its (partition, offset)."""
        result = {}

        def delivered(err, msg):
            result["err"], result["msg"] = err, msg

        self._producer.produce(SOURCE, value=data, headers=[(ORIGIN_HEADER, b"console")], on_delivery=delivered)
        self._producer.flush(10)
        if "msg" not in result:
            raise KafkaException("no delivery report within 10 s — is Kafka reachable?")
        if result["err"] is not None:
            raise KafkaException(result["err"])
        partition, offset = result["msg"].partition(), result["msg"].offset()
        self._correlator.mark_sent(partition, offset)
        return partition, offset

    def start(self):
        threading.Thread(target=self._consume, name="bus-consumer", daemon=True).start()

    def stop(self):
        self._stop.set()

    def _consume(self):
        consumer = Consumer({
            **self._client,
            # A fresh group each start: the demo shows what happens from now on.
            "group.id": f"sembus-demo-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "latest",
            "enable.auto.commit": False,
        })
        consumer.subscribe([SOURCE, SEMANTIC, DEAD_LETTER],
                           on_assign=lambda c, partitions: partitions and self._assigned.set())
        try:
            while not self._stop.is_set():
                msg = consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    log.warning("consumer: %s", msg.error())
                    continue
                try:
                    self._dispatch(msg)
                except Exception:  # one odd record must not stop the demo
                    log.exception("could not handle %s@%s/%s", msg.topic(), msg.partition(), msg.offset())
        finally:
            consumer.close()

    def _dispatch(self, msg):
        headers = {k: (v.decode("utf-8", errors="replace") if v is not None else "")
                   for k, v in (msg.headers() or [])}
        value = msg.value() or b""
        if msg.topic() == SOURCE:
            self._correlator.on_input(msg.partition(), msg.offset(), value, msg.timestamp()[1] / 1000 or time.time(),
                                      from_demo=headers.get(ORIGIN_HEADER) == "console")
        elif msg.topic() == SEMANTIC:
            self._correlator.on_published(int(headers["ai4work.source.partition"]),
                                          int(headers["ai4work.source.offset"]), value, _ai4work(headers))
        elif msg.topic() == DEAD_LETTER:
            envelope = json.loads(value)
            source = envelope.get("source", {})
            self._correlator.on_quarantined(int(source["partition"]), int(source["offset"]), envelope,
                                            _ai4work(headers))


def _ai4work(headers: dict) -> dict:
    return {k: v for k, v in headers.items() if k.startswith("ai4work.")}
