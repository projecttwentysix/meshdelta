"""Operational behaviour: listen-only mode, durable de-duplication, `--check`.

These tests do not bridge a message to prove a point about the bridge itself; they
cover the knobs an operator relies on when the bridge runs unattended.
"""

from __future__ import annotations

import time
from pathlib import Path

from support import (
    BOT_USERID,
    BOT_USERID_STR,
    CHANNEL,
    CHAT_ID,
    ROOT_TOPIC,
    bot_config,
    decode_envelope,
    is_outgoing_text,
    run_check,
    text_envelope,
    wait_logged,
    wait_ready,
)

TEXT_TOPIC = f"msh/US/2/e/{CHANNEL}/{BOT_USERID_STR}"


def test_listen_only_bridges_in_but_never_sends(probe, start_bot, dc):
    """A listen-only broker still fills Delta Chat, but publishes nothing to the radio."""
    bot = start_bot(label="listen", outbound_mode="listen_only")
    # No NODEINFO announcement in this mode, so wait for the connection itself.
    wait_logged(bot, "connected")

    envelope = text_envelope(0xAABBCCDD, "quiet please")
    probe.publish(f"{ROOT_TOPIC}/2/e/{CHANNEL}/!aabbccdd", envelope.SerializeToString())

    dc.wait_for(
        lambda e: e["type"] == "sent" and e["text"] == "quiet please" and e["chat_id"] == CHAT_ID,
        timeout=25,
        description="inbound message in listen-only mode",
    )

    mark = probe.mark()
    dc.incoming("should stay inside", addr="alice@example.com", name="Alice")
    probe.expect_none(
        lambda m: m.topic == TEXT_TOPIC and decode_envelope(m.payload).get("text") == "Alice: should stay inside",
        timeout=5,
        since=mark,
    )


def test_packet_is_not_bridged_twice_after_restart(probe, start_bot, dc):
    """The de-dupe window lives in SQLite, so a restart must not re-deliver a packet."""
    first = start_bot(label="dedupe-first")
    wait_ready(probe, first)

    envelope = text_envelope(0xAABBCCDD, "only once", packet_id=777001)
    probe.publish(f"{ROOT_TOPIC}/2/e/{CHANNEL}/!aabbccdd", envelope.SerializeToString())
    dc.wait_for(
        lambda e: e["type"] == "sent" and e["text"] == "only once",
        timeout=25,
        description="first delivery",
    )

    first.stop()
    database = first.workdir / "seen.sqlite3"
    assert database.exists(), f"no dedupe database after the first delivery: {sorted(first.workdir.iterdir())}"
    second = start_bot(label="dedupe-second", workdir=first.workdir)
    wait_ready(probe, second)

    mark = dc.mark()
    probe.publish(f"{ROOT_TOPIC}/2/e/{CHANNEL}/!aabbccdd", envelope.SerializeToString())
    dc.expect_none(
        lambda e: e["type"] == "sent" and e["text"] == "only once",
        timeout=4,
        since=mark,
    )

    # A different packet id from the same node must still come through.
    fresh = text_envelope(0xAABBCCDD, "a new one", packet_id=777002)
    probe.publish(f"{ROOT_TOPIC}/2/e/{CHANNEL}/!aabbccdd", fresh.SerializeToString())
    dc.wait_for(
        lambda e: e["type"] == "sent" and e["text"] == "a new one",
        timeout=25,
        description="message after the duplicate",
    )


def test_check_accepts_a_valid_config(tmp_path: Path):
    config_text = bot_config(1883)
    code, output = run_check(tmp_path, config_text=config_text)
    assert code == 0, output
    assert "routes: 1" in output
    assert f"chat {CHAT_ID} <-> default/{CHANNEL}" in output


def test_check_rejects_a_chat_without_a_key(tmp_path: Path):
    # Map a channel that has no key: the message could never be encrypted.
    config_text = bot_config(1883).split("[chats]")[0] + "[chats]\norphan = 99\n"
    code, output = run_check(tmp_path, config_text=config_text)
    assert code == 1, output
    assert "has no channel key" in output


def test_check_rejects_a_bad_key(tmp_path: Path):
    config_text = bot_config(1883).replace("1PG7OiApB1nwvP+rz05pAQ==", "not-base64!!!")
    code, output = run_check(tmp_path, config_text=config_text)
    assert code == 1, output
    assert "not valid base64" in output
