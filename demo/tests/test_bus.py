# SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
# SPDX-License-Identifier: MIT
from app.bus import Bus, security_from_env
from app.correlator import Correlator

SCRAM_ENV = {
    "KAFKA_SECURITY_PROTOCOL": "SASL_PLAINTEXT",
    "KAFKA_SASL_MECHANISM": "SCRAM-SHA-512",
    "KAFKA_SASL_USERNAME": "sembus-demo",
    "KAFKA_SASL_PASSWORD": "secret",
}


def test_login_settings_come_from_the_environment():
    assert security_from_env(SCRAM_ENV) == {
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanism": "SCRAM-SHA-512",
        "sasl.username": "sembus-demo",
        "sasl.password": "secret",
    }


def test_no_login_when_nothing_is_set_or_values_are_empty():
    assert security_from_env({}) == {}
    assert security_from_env({"KAFKA_SASL_USERNAME": "", "PATH": "/bin"}) == {}


def test_producer_and_consumer_share_the_login_settings():
    bus = Bus("broker:9092", Correlator(), security_from_env(SCRAM_ENV))
    assert bus._client == {"bootstrap.servers": "broker:9092", **security_from_env(SCRAM_ENV)}
    assert Bus("broker:9092", Correlator())._client == {"bootstrap.servers": "broker:9092"}
