# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]
### Added
- End-to-end test suite (`tests/`) that runs `bot.py` against a real TLS MQTT
  broker and a fake Delta Chat RPC server: bridging in both directions, node
  info persistence, admin commands, transport failover, and MQTT reconnection.
- Several MQTT brokers behind one Delta Chat account: `[general] brokers` lists
  them, each gets `[broker:<name>]`, `[keys:<name>]` and `[chats:<name>]`. Every
  broker connects, subscribes and reconnects on its own, so one being down does
  not affect the others. The single-broker `[mqtt]`/`[keys]`/`[chats]` file keeps
  working unchanged (it becomes the broker named `default`).
- De-duplication of packets heard by more than one broker: `(sender, packet id)`
  is remembered for five minutes, so the same mesh message is bridged once.
- Multi-broker end-to-end tests: routing to the right broker, per-broker
  announcements, de-duplication, and a dead broker not blocking a healthy one.

### Changed
- Outgoing messages are published into the event loop that owns the broker's
  client (`asyncio.run_coroutine_threadsafe`) instead of building a new loop per
  message with `asyncio.run()`.
- `nodes.json` is written atomically (temporary file + `os.replace`), so a
  crash mid-write cannot leave a truncated sender-name cache.
- `/bridge` reports the broker name as well when more than one broker is
  configured.

## [1.1.0] - 2026-06-24
### Added
- Support for multi-transport SMTP/IMAP relays.
- Chat admin commands: `/transports`, `/addtransport`, `/rmtransport`, `/setprimary`.
- Verification of admin commands via `admin_email` config option in `mqtt.conf`.
- Automatic failover mechanism with exponential backoff on `MSG_FAILED` event.
