"""Reactions and replies across the bridge.

Meshtastic carries a reaction as a TEXT_MESSAGE_APP packet with `emoji` set, the emoji
itself in the payload and `reply_id` pointing at the message being reacted to; a reply
is the same packet with only `reply_id` set. Both directions need a table that maps
mesh packet ids to Delta Chat message ids, because that is what those fields address.
"""

from __future__ import annotations

from support import (
    CHANNEL,
    BOT_USERID_STR,
    decode_envelope,
    text_envelope,
    wait_logged,
    wait_ready,
)


def _text_topic() -> str:
    return f"msh/US/2/e/{CHANNEL}/{BOT_USERID_STR}"


def _mesh_text(text: str):
    def predicate(message):
        if not message.topic.endswith(f"/2/e/{CHANNEL}/{BOT_USERID_STR}"):
            return False
        try:
            info = decode_envelope(message.payload)
        except Exception:
            return False
        return info["text"] == text

    return predicate


def test_mesh_reaction_is_delivered_to_delta_chat(bot, probe, dc):
    packet_id = 555001
    probe.publish(
        _text_topic(),
        text_envelope(0xAABBCCDD, "react to me", packet_id=packet_id).SerializeToString(),
    )
    sent = dc.wait_for(
        lambda e: e.get("type") == "sent" and e["text"] == "react to me",
        timeout=25,
        description="bridged message",
    )

    probe.publish(
        _text_topic(),
        text_envelope(0xAABBCCDD, "👍", packet_id=555002, reply_id=packet_id, emoji=True).SerializeToString(),
    )

    reaction = dc.wait_for(
        lambda e: e.get("type") == "rpc" and e.get("method") == "send_reaction",
        timeout=25,
        description="reaction delivered to Delta Chat",
    )
    assert reaction["reaction"] == "👍"
    assert reaction["msg_id"] == sent["msg_id"]


def test_delta_chat_reaction_reaches_the_mesh(bot, probe, dc):
    dc.incoming("react from dc", message_id=4242)

    bridged = probe.wait_for(_mesh_text("Alice: react from dc"), timeout=25)
    mesh_id = decode_envelope(bridged.payload)["packet_id"]

    dc.reaction(4242, "❤️")

    def is_tapback(message):
        if not message.topic.endswith(f"/2/e/{CHANNEL}/{BOT_USERID_STR}"):
            return False
        try:
            info = decode_envelope(message.payload)
        except Exception:
            return False
        return info["emoji"] and info["reply_id"] == mesh_id and info["text"] == "❤️"

    tapback = probe.wait_for(is_tapback, timeout=25, description="tapback in the mesh")
    info = decode_envelope(tapback.payload)
    assert info["portnum"] == 1  # TEXT_MESSAGE_APP
    assert info["reply_id"] == mesh_id


def test_reaction_to_an_unknown_message_is_dropped(probe, start_bot, dc):
    """A reaction for a packet the bridge never saw must not become a stray emoji text."""
    bot = start_bot(label="unknown-reaction")
    wait_ready(probe, bot)

    dc_mark = dc.mark()
    probe.publish(
        _text_topic(),
        text_envelope(0xAABBCCDD, "👎", packet_id=555100, reply_id=999999, emoji=True).SerializeToString(),
    )

    wait_logged(bot, "is not known here")
    dc.expect_none(lambda e: e.get("type") == "sent", timeout=1, since=dc_mark)


def test_mesh_reply_is_quoted_in_delta_chat(bot, probe, dc):
    packet_id = 556001
    probe.publish(
        _text_topic(),
        text_envelope(0xAABBCCDD, "original", packet_id=packet_id).SerializeToString(),
    )
    sent = dc.wait_for(
        lambda e: e.get("type") == "sent" and e["text"] == "original",
        timeout=25,
        description="original message",
    )

    probe.publish(
        _text_topic(),
        text_envelope(0xAABBCCDD, "answer", packet_id=556002, reply_id=packet_id).SerializeToString(),
    )
    reply = dc.wait_for(
        lambda e: e.get("type") == "sent" and e["text"] == "answer",
        timeout=25,
        description="reply in Delta Chat",
    )
    assert reply["quoted_msg"] == sent["msg_id"]


def test_delta_chat_reply_carries_the_mesh_reply_id(bot, probe, dc):
    dc.incoming("original from dc", message_id=9001)
    bridged = probe.wait_for(_mesh_text("Alice: original from dc"), timeout=25)
    mesh_id = decode_envelope(bridged.payload)["packet_id"]

    dc.incoming("answer from dc", message_id=9002, reply_to=9001)
    answer = probe.wait_for(_mesh_text("Alice: answer from dc"), timeout=25)
    assert decode_envelope(answer.payload)["reply_id"] == mesh_id
