"""End-to-end admin command tests over the Delta Chat side of the bridge."""

from __future__ import annotations

import pytest

from support import ADMIN_EMAIL, BOT_USERID_STR, CHANNEL, CHAT_ID, wait_ready

ADMIN_REJECT = "Only the bot administrator"


def sent_with(fragment: str):
    return lambda e: (
        e.get("type") == "sent" and e.get("chat_id") == CHAT_ID and fragment in (e.get("text") or "")
    )


def test_non_admin_cannot_list_transports(bot, dc):
    mark = dc.mark()
    dc.incoming("/transports", addr="bob@example.com", name="Bob")

    event = dc.wait_for(sent_with(ADMIN_REJECT), timeout=20, description="admin rejection", since=mark)
    assert "Mail Relays" not in (event["text"] or "")


def test_non_admin_cannot_add_transport(bot, dc):
    mark = dc.mark()
    dc.incoming("/addtransport evil@example.com hunter2", addr="bob@example.com", name="Bob")

    dc.wait_for(sent_with(ADMIN_REJECT), timeout=20, since=mark)
    dc.expect_none(lambda e: e.get("type") == "rpc", timeout=1.5, since=mark)


def test_admin_lists_transports(bot, dc):
    mark = dc.mark()
    dc.incoming("/transports", addr=ADMIN_EMAIL, name="Admin")

    event = dc.wait_for(sent_with("Mail Relays"), timeout=20, since=mark)
    text = event["text"]
    assert "primary@example.com" in text
    assert "backup@example.com" in text
    assert "✅ (Primary)" in text
    assert "🔄 (Backup)" in text


def test_admin_manages_transport_lifecycle(bot, dc):
    mark = dc.mark()

    dc.incoming("/addtransport new@example.com s3cret", addr=ADMIN_EMAIL, name="Admin")
    dc.wait_for(sent_with("Transport added"), timeout=20, since=mark)
    added = dc.wait_for(
        lambda e: e.get("type") == "rpc" and e.get("method") == "add_or_update_transport",
        timeout=10,
        since=mark,
    )
    assert added["addr"] == "new@example.com"

    dc.incoming("/setprimary new@example.com", addr=ADMIN_EMAIL, name="Admin")
    dc.wait_for(sent_with("Primary set to"), timeout=20, since=mark)
    configured = dc.wait_for(
        lambda e: e.get("type") == "rpc" and e.get("method") == "set_config" and e.get("key") == "configured_addr",
        timeout=10,
        since=mark,
    )
    assert configured["value"] == "new@example.com"

    list_mark = dc.mark()
    dc.incoming("/transports", addr=ADMIN_EMAIL, name="Admin")
    listing = dc.wait_for(sent_with("Mail Relays"), timeout=20, since=list_mark)
    line = next(line for line in listing["text"].splitlines() if "new@example.com" in line)
    assert "Primary" in line

    dc.incoming("/rmtransport new@example.com", addr=ADMIN_EMAIL, name="Admin")
    dc.wait_for(sent_with("removed"), timeout=20, since=mark)
    removed = dc.wait_for(
        lambda e: e.get("type") == "rpc" and e.get("method") == "delete_transport",
        timeout=10,
        since=mark,
    )
    assert removed["addr"] == "new@example.com"


def test_admin_commands_are_disabled_without_admin_email(probe, start_bot, dc):
    bot = start_bot(admin_email="")
    wait_ready(probe, bot)

    mark = dc.mark()
    dc.incoming("/transports", addr=ADMIN_EMAIL, name="Admin")
    dc.wait_for(sent_with(ADMIN_REJECT), timeout=20, since=mark)
    dc.expect_none(lambda e: e.get("type") == "rpc", timeout=1.5, since=mark)


def test_bridge_command_reports_chat_mapping(bot, dc):
    mark = dc.mark()
    dc.incoming("/bridge", addr="anyone@example.com", name="Anyone")

    event = dc.wait_for(sent_with("meshtastic chat id"), timeout=20, since=mark)
    assert f"This chat's id is {CHAT_ID}" in event["text"]
    assert "longfast" in event["text"]


@pytest.mark.parametrize("command", ["/help", "/unknown", "/Transports-typo"])
def test_unknown_commands_are_ignored(bot, probe, dc, command):
    probe_mark = probe.mark()
    dc_mark = dc.mark()
    dc.incoming(command, addr=ADMIN_EMAIL, name="Admin")

    dc.expect_none(lambda e: e.get("type") == "sent", timeout=2, since=dc_mark)
    probe.expect_none(lambda m: m.topic.endswith(f"/2/e/{CHANNEL}/{BOT_USERID_STR}"), timeout=1, since=probe_mark)


def test_admin_command_is_not_bridged_to_mqtt(bot, probe, dc):
    probe_mark = probe.mark()
    mark = dc.mark()
    dc.incoming("/transports", addr=ADMIN_EMAIL, name="Admin")
    dc.wait_for(sent_with("Mail Relays"), timeout=20, since=mark)

    probe.expect_none(lambda m: m.topic.endswith(f"/2/e/{CHANNEL}/{BOT_USERID_STR}"), timeout=2, since=probe_mark)
