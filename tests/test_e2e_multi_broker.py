"""End-to-end tests for several MQTT brokers behind one Delta Chat account.

What a single broker could not show: per-chat routing to the right server, one
broker failing without taking the other down, and the same mesh packet heard on
two brokers being bridged once. The Delta Chat side is the same fake RPC server
as the rest of the suite; both MQTT servers are real TLS brokers.
"""

from __future__ import annotations

import pytest

from support import (
    BOT_USERID_STR,
    CHANNEL,
    CHAT_ID,
    KEY,
    ROOT_TOPIC,
    Broker,
    MqttProbe,
    decode_envelope,
    free_port,
    text_envelope,
    wait_ready,
)

CHAT_A = CHAT_ID
CHAT_B = 14
CHANNEL_B = "home"
# Both channels use the same Meshtastic key; the name is what differs.
KEYS_ALL = {CHANNEL: KEY, CHANNEL_B: KEY}


def two_brokers(port_a: int, port_b: int, *, channel_b: str = CHANNEL_B) -> list[dict]:
    """Broker A is the legacy `default` one; B is named `home`."""
    return [
        {"name": "default", "port": port_a, "channel": CHANNEL, "chat_id": CHAT_A},
        {"name": "home", "port": port_b, "channel": channel_b, "chat_id": CHAT_B},
    ]


def outgoing_on(channel: str, text: str):
    """Predicate: an outgoing text packet for `channel` whose body is `text`."""

    def predicate(message) -> bool:
        if not message.topic.endswith(f"/2/e/{channel}/{BOT_USERID_STR}"):
            return False
        try:
            return decode_envelope(message.payload, KEYS_ALL)["text"] == text
        except Exception:
            return False

    return predicate


@pytest.fixture(scope="module")
def broker_b(certs):
    instance = Broker(certs)
    instance.start()
    try:
        yield instance
    finally:
        instance.stop()


@pytest.fixture
def probe_b(broker_b, certs):
    client = MqttProbe(broker_b.port, certs.ca)
    try:
        yield client
    finally:
        client.close()


def test_each_broker_gets_its_own_node_announcement(broker, broker_b, probe, probe_b, start_bot):
    bot = start_bot(brokers=two_brokers(broker.port, broker_b.port))
    wait_ready(probe, bot)

    home = probe_b.wait_for(
        lambda message: f"/2/e/{CHANNEL_B}/" in message.topic,
        timeout=25,
        description="node announcement on the home broker",
    )
    info = decode_envelope(home.payload, KEYS_ALL)
    assert info["channel_id"] == CHANNEL_B
    # The default broker keeps the historical name; the others say which one they are.
    assert info["user"]["long_name"] == "Project26 Mail (home)"


def test_delta_chat_message_goes_only_to_its_own_broker(
    broker, broker_b, probe, probe_b, start_bot, dc
):
    bot = start_bot(brokers=two_brokers(broker.port, broker_b.port))
    wait_ready(probe, bot)
    probe_b.wait_for(
        lambda message: f"/2/e/{CHANNEL_B}/" in message.topic,
        timeout=25,
        description="home broker subscription",
    )

    mark_a = probe.mark()
    mark_b = probe_b.mark()
    dc.incoming("только на home", chat_id=CHAT_B, addr="alice@example.com", name="Alice")

    message = probe_b.wait_for(
        outgoing_on(CHANNEL_B, "Alice: только на home"),
        timeout=25,
        since=mark_b,
        description="message published to the home broker",
    )
    info = decode_envelope(message.payload, KEYS_ALL)
    assert info["channel_id"] == CHANNEL_B
    # Nothing may leak onto the other broker.
    probe.expect_none(outgoing_on(CHANNEL_B, "Alice: только на home"), timeout=1.5, since=mark_a)


def test_message_from_home_broker_lands_in_its_chat(
    broker, broker_b, probe, probe_b, start_bot, dc
):
    bot = start_bot(brokers=two_brokers(broker.port, broker_b.port), nodes={"!aabbccdd": "Mecha"})
    wait_ready(probe, bot)
    probe_b.wait_for(
        lambda message: f"/2/e/{CHANNEL_B}/" in message.topic,
        timeout=25,
        description="home broker subscription",
    )

    mark = dc.mark()
    envelope = text_envelope(0xAABBCCDD, "ping from home")
    envelope.channel_id = CHANNEL_B
    probe_b.publish(f"{ROOT_TOPIC}/2/e/{CHANNEL_B}/!aabbccdd", envelope.SerializeToString())

    event = dc.wait_for(
        lambda e: e["type"] == "sent" and e["text"] == "ping from home",
        timeout=25,
        since=mark,
        description="message bridged from the home broker",
    )
    assert event["chat_id"] == CHAT_B
    assert event["override_sender_name"] == "Mecha"


def test_same_packet_on_two_brokers_is_bridged_once(
    broker, broker_b, probe, probe_b, start_bot, dc
):
    # Both brokers carry the same channel; only one of the two copies may reach Delta Chat.
    bot = start_bot(brokers=two_brokers(broker.port, broker_b.port, channel_b=CHANNEL))
    wait_ready(probe, bot)
    probe_b.wait_for(
        lambda message: f"/2/e/{CHANNEL}/" in message.topic,
        timeout=25,
        description="home broker subscription",
    )

    mark = dc.mark()
    payload = text_envelope(0xAABBCCDD, "heard twice").SerializeToString()
    probe.publish(f"{ROOT_TOPIC}/2/e/{CHANNEL}/!aabbccdd", payload)
    probe_b.publish(f"{ROOT_TOPIC}/2/e/{CHANNEL}/!aabbccdd", payload)

    dc.wait_for(
        lambda e: e["type"] == "sent" and e["text"] == "heard twice",
        timeout=25,
        since=mark,
        description="the packet bridged exactly once",
    )
    after_first = dc.mark()
    dc.expect_none(
        lambda e: e["type"] == "sent" and e["text"] == "heard twice",
        timeout=2,
        since=after_first,
    )
    delivered = [e for e in dc.since(mark) if e["type"] == "sent" and e["text"] == "heard twice"]
    assert len(delivered) == 1, delivered


def test_broken_broker_does_not_block_the_healthy_one(broker, probe, start_bot, dc):
    brokers = [
        {"name": "default", "port": broker.port, "channel": CHANNEL, "chat_id": CHAT_A},
        {"name": "offline", "port": free_port(), "channel": "offline", "chat_id": CHAT_B},
    ]
    bot = start_bot(brokers=brokers)

    # The announcement only arrives if the unreachable broker did not stop startup.
    wait_ready(probe, bot)

    mark = probe.mark()
    dc.incoming("живой брокер", addr="alice@example.com", name="Alice")
    probe.wait_for(
        outgoing_on(CHANNEL, "Alice: живой брокер"),
        timeout=25,
        since=mark,
        description="publish through the healthy broker",
    )
