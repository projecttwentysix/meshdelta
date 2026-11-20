# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]
### Removed
- Manual transport failover, along with `/setprimary` and the `configured_addr`
  bookkeeping behind it. Core 2.64 switches to another SMTP transport when the
  current one returns an error, and core 2.66 removed `configured_addr`
  entirely, so the bot was setting a config key that no longer exists.

### Changed
- Delta Chat core and client pinned to 2.69.0 (they are released together);
  `deltachat2`/`deltabot-cli` dropped from the runtime pins — `cli.py` is not in
  this repository and bot.py never imports them.
- `/transports` lists the relays without a primary marker and says that a relay
  is picked automatically.

### Added
- Outgoing text is cut to `max_text_bytes` (default 227) **UTF-8 bytes**: Meshtastic
  carries text in one packet, and a long Cyrillic message overflows a naive character
  slice. Truncated text ends with `…`.
- `message_delay_seconds` (default 2.2) paces radio sends, because firmware rejects
  phone-originated sends that are closer than about two seconds.
- MQTT reconnects use exponential backoff (5 s doubling up to 5 minutes) instead of a
  fixed five-second retry.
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
