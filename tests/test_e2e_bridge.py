"""End-to-end bridging tests: Delta Chat <-> MQTT/Meshtastic.

Each test drives a real bot.py subprocess over a real (TLS) MQTT broker. Only
the Delta Chat RPC server is replaced by tests/dc_fake.
"""

from __future__ import annotations

import json
import time

from support import (
    BOT_USERID,
    BOT_USERID_STR,
    CHANNEL,
    CHAT_ID,
    NODEINFO_APP,
    TEXT_MESSAGE_APP,
    decode_envelope,
    is_bot_announcement,
    is_outgoing_text,
    nodeinfo_envelope,
    text_envelope,
    wait_ready,
)


def test_startup_announces_itself_as_node(bot, probe):
    announcement = probe.wait_for(is_bot_announcement, timeout=20)
    assert announcement.topic == f"msh/US/2/e/{CHANNEL}/{BOT_USERID_STR}"
    info = decode_envelope(announcement.payload)
    assert info["from"] == BOT_USERID_STR
    assert info["user"] == {
        "id": BOT_USERID_STR,
        "short_name": "MAIL",
        "long_name": "Project26 Mail",
    }


def test_delta_chat_message_is_bridged_to_mqtt(bot, probe, dc):
    dc.incoming("hello mesh", addr="alice@example.com", name="Alice")

    message = probe.wait_for(is_outgoing_text("Alice: hello mesh"), timeout=25)
    assert message.topic == f"msh/US/2/e/{CHANNEL}/{BOT_USERID_STR}"
    info = decode_envelope(message.payload)
    assert info["channel_id"] == CHANNEL
    assert info["from"] == BOT_USERID_STR
    assert info["portnum"] == TEXT_MESSAGE_APP


def test_mqtt_message_is_bridged_to_delta_chat(probe, start_bot, dc):
    bot = start_bot(nodes={"!aabbccdd": "Mecha"})
    wait_ready(probe, bot)

    envelope = text_envelope(0xAABBCCDD, "ping from the mesh")
    probe.publish(f"msh/US/2/e/{CHANNEL}/!aabbccdd", envelope.SerializeToString())

    event = dc.wait_for(
        lambda e: e["type"] == "sent" and e["text"] == "ping from the mesh" and e["chat_id"] == CHAT_ID,
        timeout=25,
        description="bridged mesh message",
    )
    assert event["override_sender_name"] == "Mecha"


def test_nodeinfo_is_persisted_and_used_as_sender_name(probe, start_bot, dc):
    bot = start_bot(nodes={})
    wait_ready(probe, bot)

    node_id = 0x01020304
    probe.publish(
        f"msh/US/2/e/{CHANNEL}/!01020304",
        nodeinfo_envelope(node_id, "TST", "Test Node").SerializeToString(),
    )

    nodes_path = bot.workdir / "nodes.json"
    deadline = time.time() + 20
    while time.time() < deadline:
        try:
            nodes = json.loads(nodes_path.read_text())
        except (FileNotFoundError, json.JSONDecodeError):
            nodes = {}
        if nodes.get("!01020304") == "Test Node":
            break
        time.sleep(0.1)
    else:
        raise AssertionError(f"nodes.json was not updated: {nodes_path.read_text()!r}")

    probe.publish(
        f"msh/US/2/e/{CHANNEL}/!01020304",
        text_envelope(node_id, "known node here").SerializeToString(),
    )
    event = dc.wait_for(
        lambda e: e["type"] == "sent" and e["text"] == "known node here",
        timeout=25,
        description="message from known node",
    )
    assert event["override_sender_name"] == "Test Node"


def test_chat_without_channel_mapping_is_ignored(bot, probe, dc):
    dc.incoming("not for the mesh", chat_id=999)
    dc.expect_none(lambda e: e["type"] == "sent" and e["text"] == "Alice: not for the mesh", timeout=2)
    probe.expect_none(is_outgoing_text("Alice: not for the mesh"), timeout=2)


def test_own_messages_are_not_echoed_back(bot, probe, dc):
    envelope = text_envelope(BOT_USERID, "echo?")
    probe.publish(f"msh/US/2/e/{CHANNEL}/{BOT_USERID_STR}", envelope.SerializeToString())

    dc.expect_none(lambda e: e["type"] == "sent" and e["text"] == "echo?", timeout=2)


def test_blank_delta_chat_message_is_not_published(bot, probe, dc):
    mark = probe.mark()
    dc.incoming("   ")
    probe.expect_none(lambda m: m.topic.endswith(f"/2/e/{CHANNEL}/{BOT_USERID_STR}"), timeout=2, since=mark)


def test_long_message_is_cut_to_the_radio_budget(bot, probe, dc):
    """A long Delta Chat message has to fit one Meshtastic packet.

    The text is cut by bytes, not characters: the 400 Cyrillic letters below are
    800 bytes, and a naive character slice would still overflow the packet.
    """
    dc.incoming("я" * 400, addr="alice@example.com", name="Alice")

    def is_truncated_text(message):
        if not message.topic.endswith(f"/2/e/{CHANNEL}/{BOT_USERID_STR}"):
            return False
        try:
            text = decode_envelope(message.payload).get("text") or ""
        except Exception:
            return False
        return text.startswith("Alice: ")

    message = probe.wait_for(is_truncated_text, timeout=25, description="truncated outgoing text")
    text = decode_envelope(message.payload)["text"]
    assert text.startswith("Alice: ")
    assert text.endswith("…")
    assert len(text.encode("utf-8")) <= 227


def test_unknown_sender_is_asked_for_its_user_info(bot, probe, dc):
    """A name-less node gets a direct NODEINFO request, like the app's "fetch user info"."""
    stranger = 0x0BADF00D
    probe.publish(
        f"msh/US/2/e/{CHANNEL}/!0badf00d",
        text_envelope(stranger, "who am i").SerializeToString(),
    )

    # The message is still bridged, with the short id as the name.
    event = dc.wait_for(
        lambda e: e["type"] == "sent" and e["text"] == "who am i",
        timeout=25,
        description="message from an unknown node",
    )
    assert event["override_sender_name"] == "0badf00d"

    request = probe.wait_for(
        lambda m: decode_envelope(m.payload)["portnum"] == NODEINFO_APP
        and decode_envelope(m.payload)["to"] == stranger
        and decode_envelope(m.payload)["want_response"],
        timeout=15,
        description="node info request for the stranger",
    )
    assert request.topic == f"msh/US/2/e/{CHANNEL}/{BOT_USERID_STR}"


def test_node_info_reply_names_the_sender(probe, start_bot, dc):
    bot = start_bot(label="names")
    wait_ready(probe, bot)

    probe.publish(
        f"msh/US/2/e/{CHANNEL}/!aabbccdd",
        nodeinfo_envelope(0xAABBCCDD, "MEC", "Mecha").SerializeToString(),
    )
    time.sleep(0.5)
    probe.publish(
        f"msh/US/2/e/{CHANNEL}/!aabbccdd",
        text_envelope(0xAABBCCDD, "now you know me").SerializeToString(),
    )

    event = dc.wait_for(
        lambda e: e["type"] == "sent" and e["text"] == "now you know me",
        timeout=25,
        description="message after the node info reply",
    )
    assert event["override_sender_name"] == "Mecha"
