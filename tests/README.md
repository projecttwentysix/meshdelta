# meshdelta end-to-end tests

These tests exercise the **real** `bot.py` process end to end:

```
Delta Chat side            bridge                         Meshtastic side
┌──────────────────┐   ┌──────────────┐   TLS   ┌─────────────────────┐
│ tests/dc_fake    │◄──│  bot.py      │◄───────►│ amqtt broker        │
│ (fake RPC server)│   │  (subprocess)│         │ + paho probe client │
└──────────────────┘   └──────────────┘         └─────────────────────┘
```

* `bot.py` runs as a subprocess, exactly as in production, with its own
  `mqtt.conf`, `nodes.json` and working directory.
* MQTT is a real TLS broker (`tests/broker_runner.py`, amqtt), and the tests
  see exactly the bytes the bot publishes by subscribing to `msh/#`.
* The Meshtastic packets are built and decoded by `tests/support.py`, which is
  an independent implementation of the wire format (AES-CTR, protobuf,
  envelope) — a bug in `bot.py` cannot make a test pass by construction.
* Only the Delta Chat RPC server is faked (`tests/dc_fake/deltachat_rpc_client`),
  because the real one needs `deltachat-rpc-server` and a provisioned e-mail
  account. The fake implements the API surface `bot.py` uses and talks to the
  test over a local JSON socket: it can inject incoming messages and records
  everything the bot sends (`send_message`, transport changes).

## What is covered

| File | Scenarios |
| --- | --- |
| `test_e2e_bridge.py` | startup NODEINFO announcement; DC → MQTT (text + sender prefix); MQTT → DC (decryption + `nodes.json` sender names); unmapped chats; own-message filtering; blank messages |
| `test_e2e_admin.py` | admin commands (`/transports`, `/addtransport`, `/rmtransport`), rejection of non-admins, commands disabled without `admin_email`, `/bridge`, unknown commands (including the retired `/setprimary`) not bridged |
| `test_e2e_resilience.py` | reconnection after a broker restart (regression test for #1) |
| `test_e2e_reactions.py` | tapbacks and replies in both directions, and a reaction to an unknown packet being dropped |
| `test_e2e_operations.py` | `outbound_mode = listen_only`, de-duplication surviving a bot restart, and `bot.py --check` on valid and broken configs |
| `test_e2e_multi_broker.py` | several brokers: per-broker announcements, routing a Delta Chat chat to its own broker, a message from the second broker landing in its chat, one packet heard twice bridged once, and an unreachable broker not blocking a healthy one |

## Requirements

* Python 3.11+
* No system MQTT broker or mail account needed; TLS certificates are generated
  on the fly.

## Setup

```bash
python3 -m pip install --target .pylibs -r tests/requirements-test.txt
```

## Run

```bash
bash tests/run.sh            # whole suite, ~40 s
bash tests/run.sh -k bridge -x   # any extra args are passed to pytest
bash tests/run.sh --durations=10
```

`tests/run.sh` (run it with `bash` if the executable bit is not set) puts
`.pylibs` on `PYTHONPATH` for the test process *and* the broker/bot
subprocesses. Override the dependency directory with
`MESHDELTA_PYLIBS=/path/to/deps`. If the dependencies are installed globally,
plain `python3 -m pytest tests` also works.

## Test layout

```
tests/
├── conftest.py                  # fixtures: certs, broker, DC control, probe, bot factory
├── support.py                   # wire format, broker/probe, fake-DC control, bot spawner
├── broker_runner.py             # amqtt subprocess (TLS listener)
├── dc_fake/deltachat_rpc_client # fake Delta Chat RPC client used by the bot process
├── test_e2e_bridge.py
├── test_e2e_admin.py
├── test_e2e_resilience.py
└── test_e2e_multi_broker.py
```

Useful fixtures:

* `probe` — paho client subscribed to `msh/#`; `probe.wait_for(...)`,
  `probe.mark()` / `since=mark` to ignore earlier traffic.
* `dc` — fake Delta Chat control; `dc.incoming(...)`, `dc.send(type="msg_failed", ...)`,
  `dc.wait_for(...)`, `dc.mark()`.
* `start_bot(...)` — spawn a bot with custom `admin_email`, `chats` or `nodes.json`.
* `bot` — a default started bot that already announced itself.

Failures automatically print the bot's stdout/stderr when the startup
announcement is missing; logs also stay in the pytest `tmp_path` directory.
