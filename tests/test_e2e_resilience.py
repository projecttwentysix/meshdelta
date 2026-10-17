"""End-to-end resilience tests: transport failover and MQTT reconnection."""

from __future__ import annotations

import time

from support import is_bot_announcement, is_outgoing_text, wait_ready


def test_failover_switches_transport_and_restores_primary(bot, dc):
    mark = dc.mark()
    dc.send(type="msg_failed", msg_id=4242)

    # First the bot retries the message on the backup transport...
    dc.wait_for(
        lambda e: e["type"] == "rpc" and e.get("method") == "set_config" and e.get("value") == "backup@example.com",
        timeout=35,
        description="switch to backup transport",
        since=mark,
    )
    # ...then it restores the primary one once the message went out.
    dc.wait_for(
        lambda e: e["type"] == "rpc"
        and e.get("method") == "set_config"
        and e.get("value") == "primary@example.com",
        timeout=35,
        description="restore primary transport",
        since=mark,
    )

    rpc_events = [e for e in dc.since(mark) if e["type"] == "rpc"]
    backup = next(
        i for i, e in enumerate(rpc_events) if e["method"] == "set_config" and e["value"] == "backup@example.com"
    )
    resent = next(i for i, e in enumerate(rpc_events) if e["method"] == "resend_messages")
    restored = next(
        i for i, e in enumerate(rpc_events) if e["method"] == "set_config" and e["value"] == "primary@example.com"
    )
    assert backup < resent < restored, rpc_events
    assert rpc_events[resent]["msg_ids"] == [4242]


def test_bot_reconnects_after_broker_restart(broker, probe, start_bot, dc):
    bot = start_bot(label="reconnect")
    wait_ready(probe, bot)

    try:
        broker.stop()
        time.sleep(1.5)
        broker.start()
        probe.reconnect()

        mark = probe.mark()
        try:
            probe.wait_for(
                is_bot_announcement,
                timeout=45,
                description="NODEINFO announcement after MQTT reconnect",
                since=mark,
            )
        except AssertionError as error:
            raise AssertionError(f"{error}\n--- bot output ---\n{bot.read_log()}") from None

        dc.incoming("after reconnect", name="Alice")
        probe.wait_for(
            is_outgoing_text("Alice: after reconnect"),
            timeout=30,
            description="DC -> MQTT bridging after reconnect",
            since=mark,
        )
    finally:
        if not broker.running:
            broker.start()
