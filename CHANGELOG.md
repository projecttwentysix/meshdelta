# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]
### Added
- End-to-end test suite (`tests/`) that runs `bot.py` against a real TLS MQTT
  broker and a fake Delta Chat RPC server: bridging in both directions, node
  info persistence, admin commands, transport failover, and MQTT reconnection.

## [1.1.0] - 2026-06-24
### Added
- Support for multi-transport SMTP/IMAP relays.
- Chat admin commands: `/transports`, `/addtransport`, `/rmtransport`, `/setprimary`.
- Verification of admin commands via `admin_email` config option in `mqtt.conf`.
- Automatic failover mechanism with exponential backoff on `MSG_FAILED` event.
