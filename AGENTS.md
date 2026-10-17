# AGENTS.md — Meshdelta Agent Playbook

This document helps other code agents make changes safely and consistently in this repo.

## Repo overview
- **Bridge purpose:** WIP **Meshtastic <-> Delta Chat** bridge.
- **Primary entrypoint:** `bot.py`
- **Most logic lives in:** `bot.py`

## Codebase structure
- `bot.py`: MQTT <-> Meshtastic message handling, DeltaChat bot hooks, admin command handlers, and retry/failover logic.
- `README.md`: High-level setup and operator commands.
- `AGENTS.md`: This file.
- `tests/`: End-to-end suite (see `tests/README.md`).

## Style & implementation rules
1. **Make minimal changes**: avoid refactors unless required.
2. **Keep logic localized**: changes related to message bridging, admin commands, or failover should remain in `bot.py`.
3. **Match existing patterns**: naming, structure, and error-handling should follow surrounding code.
4. **Prefer targeted edits**:
   - Use `search_replace` for single exact-text replacements.
   - Use `patch_file` for multi-hunk or structural edits.
5. **Do not change config format casually**: ensure `mqtt.conf` keys remain compatible with the documented `README.md` format.

## Safety rules
- Avoid logging secrets (MQTT password, cryptographic keys).
- Do not remove or weaken admin checks without explicitly understanding the security impact.

## Behavior constraints (important)
- Admin commands are enabled **only when** `admin_email` is set in `mqtt.conf`.
- Non-admin users’ admin commands must be rejected.
- Message bridging should ignore unknown/unsupported commands (public `/bridge` is handled; other `/...` commands are ignored).
- The failover logic should remain bounded (it uses a per-message snapshot cache and a max retry/attempt count).

## How to run
- Start: `python bot.py`
- E2E tests: see `tests/README.md` (install deps with
  `python3 -m pip install --target .pylibs -r tests/requirements-test.txt`,
  then run `bash tests/run.sh`; ~40 s, no external services needed).

## Commands / features in scope
Admin commands (through Delta Chat) implemented in `bot.py`:
- `/transports`
- `/addtransport <user@example.com> <password123>`
- `/rmtransport <user@example.com>`
- `/setprimary <user@example.com>`

## Agent workflow checklist
When you get a task:
1. **Read relevant files first** (at least `bot.py`, and `README.md` if configuration is involved).
2. **Identify the exact code paths** affected (MQTT publish, MQTT subscribe parsing, DeltaChat `NewMessage`, or failover handler).
3. **Implement the smallest correct change**.
4. **Verify** by running the project’s tests. `bash tests/run.sh` covers the bridge
   end to end; for a quick syntax check use `python -m py_compile bot.py`.
5. **Summarize** what changed and what to test next.

## Notes for future improvements
- Consider improving robustness of transport failover and message-state checks.
- Consider reducing noisy prints / replacing with structured logging.
