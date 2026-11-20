"""Pytest fixtures for the meshdelta end-to-end suite."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

TESTS_DIR = Path(__file__).resolve().parent
if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))

import support  # noqa: E402


@pytest.fixture(scope="session")
def certs(tmp_path_factory):
    directory = tmp_path_factory.mktemp("certs")
    return support.generate_certs(directory)


@pytest.fixture(scope="session")
def broker(certs):
    instance = support.Broker(certs)
    instance.start()
    try:
        yield instance
    finally:
        instance.stop()


@pytest.fixture
def dc():
    control = support.DcControl()
    try:
        yield control
    finally:
        control.close()


@pytest.fixture
def probe(broker, certs):
    client = support.MqttProbe(broker.port, certs.ca)
    try:
        yield client
    finally:
        client.close()


@pytest.fixture
def start_bot(broker, certs, dc, tmp_path_factory):
    started: list[support.BotProcess] = []
    counter = {"n": 0}

    def factory(**kwargs):
        counter["n"] += 1
        label = kwargs.pop("label", f"case{counter['n']}")
        workdir = kwargs.pop("workdir", None) or tmp_path_factory.mktemp(f"run-{label}")
        bot = support.spawn_bot(
            port=broker.port,
            workdir=workdir,
            dc_port=dc.port,
            ca_path=certs.ca,
            label=label,
            **kwargs,
        )
        started.append(bot)
        return bot

    try:
        yield factory
    finally:
        for bot in started:
            bot.stop()


@pytest.fixture
def bot(probe, start_bot):
    instance = start_bot(label="default")
    support.wait_ready(probe, instance)
    return instance
