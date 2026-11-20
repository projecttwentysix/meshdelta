"""End-to-end resilience tests: MQTT reconnection.

Transport failover used to live here, but core 2.64 switches SMTP relays itself
when one returns an error, and core 2.66 removed `configured_addr`, so there is
nothing left for the bot to switch.
"""

from __future__ import annotations

import time

from support import is_bot_announcement, is_outgoing_text, wait_ready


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
