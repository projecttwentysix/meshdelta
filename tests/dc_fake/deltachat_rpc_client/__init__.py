"""In-process stand-in for the real deltachat_rpc_client.

The real client needs a running ``deltachat-rpc-server`` and a configured
e-mail account, neither of which belongs in CI. This module implements just
enough of the API surface used by bot.py and talks to the test harness over a
newline-delimited JSON socket (address in ``DCTEST_CONTROL``).

Wire format
-----------
test -> bot:  {"type": "incoming", "chat_id": 13, "text": "...", "addr": "...", "display_name": "..."}
              {"type": "msg_failed", "msg_id": 777}
              {"type": "set_message_state", "msg_id": 777, "state": 24}
bot -> test:  {"type": "ready"}
              {"type": "sent", "chat_id": 13, "text": "...", "override_sender_name": name or null}
              {"type": "rpc", "method": "set_config", "key": "...", "value": "..."}  (plus method-specific fields)
"""

from __future__ import annotations

import json
import os
import socket
import threading

__all__ = ["Bot", "DeltaChat", "EventType", "Rpc", "events"]


class EventType:
    INFO = 1
    WARNING = 2
    ERROR = 3
    MSG_FAILED = 4
    INCOMING_REACTION = 5
    REACTIONS_CHANGED = 6


class RawEvent:
    def __init__(self, kind=None, msg=None, msg_id=None, reaction=None):
        self.kind = kind
        self.msg = msg
        self.msg_id = msg_id
        self.reaction = reaction


class NewMessage:
    def __init__(self, message_snapshot):
        self.message_snapshot = message_snapshot


class HookCollection:
    def __init__(self):
        self._hooks: dict[type, list] = {}

    def on(self, event_type):
        def decorator(function):
            self._hooks.setdefault(event_type, []).append(function)
            return function

        return decorator

    def _fire(self, event):
        for function in list(self._hooks.get(type(event), [])):
            function(event)


class _Sender:
    def __init__(self, addr: str, display_name: str):
        self._snapshot = {"addr": addr, "address": addr, "display_name": display_name}

    def get_snapshot(self) -> dict:
        return dict(self._snapshot)


class _Chat:
    def __init__(self, chat_id: int):
        self.id = chat_id

    def send_message(self, text=None, override_sender_name=None, quoted_msg=None, **kwargs):
        quoted_id = quoted_msg if isinstance(quoted_msg, int) else getattr(quoted_msg, "id", None)
        message_id = Rpc.instance().next_message_id()
        Rpc.instance().messages[message_id] = message_id
        _emit(
            {
                "type": "sent",
                "chat_id": self.id,
                "msg_id": message_id,
                "text": text,
                "override_sender_name": override_sender_name,
                "quoted_msg": quoted_id,
            }
        )
        return _Message(message_id)


class _Message:
    def __init__(self, message_id: int):
        self.id = message_id

    def send_reaction(self, *reaction):
        Rpc.instance().send_reaction(Account.id, self.id, "".join(reaction))
        return self


class _MessageSnapshot:
    def __init__(self, chat_id: int, text: str, addr: str, display_name: str, message_id: int = 0):
        self.chat = _Chat(chat_id)
        self.sender = _Sender(addr, display_name)
        self.text = text
        self.id = message_id
        self.quote = None


class Account:
    id = 1

    def get_chat_by_id(self, chat_id: int) -> _Chat:
        return _Chat(int(chat_id))

    def get_chat(self, chat_id: int) -> _Chat:
        return _Chat(int(chat_id))


# ---------------------------------------------------------------------------
# Control socket plumbing
# ---------------------------------------------------------------------------

_socket: socket.socket | None = None
_send_lock = threading.Lock()
_hooks: HookCollection | None = None
_control_thread: threading.Thread | None = None


def _emit(payload: dict) -> None:
    global _socket
    if _socket is None:
        return
    data = (json.dumps(payload) + "\n").encode("utf-8")
    with _send_lock:
        try:
            _socket.sendall(data)
        except OSError:
            pass


def _handle_safely(command: dict) -> None:
    try:
        _handle(command)
    except Exception as error:  # pragma: no cover - surfaced through the test log
        _emit({"type": "error", "error": repr(error)})


def _handle(command: dict) -> None:
    kind = command.get("type")
    if kind == "incoming":
        snapshot = _MessageSnapshot(
            int(command["chat_id"]),
            command.get("text", ""),
            command.get("addr", "unknown@example.com"),
            command.get("display_name", "Unknown"),
            message_id=int(command.get("id") or Rpc.instance().next_message_id()),
        )
        if command.get("reply_to"):
            snapshot.quote = _Message(int(command["reply_to"]))
        assert _hooks is not None
        _hooks._fire(NewMessage(snapshot))
    elif kind == "msg_failed":
        assert _hooks is not None
        _hooks._fire(RawEvent(kind=EventType.MSG_FAILED, msg_id=command["msg_id"]))
    elif kind == "reaction":
        assert _hooks is not None
        _hooks._fire(
            RawEvent(
                kind=EventType.INCOMING_REACTION,
                msg_id=int(command["msg_id"]),
                reaction=command.get("reaction", ""),
            )
        )
    elif kind == "set_message_state":
        Rpc.instance().messages[int(command["msg_id"])] = int(command["state"])
    elif kind == "stop":
        raise SystemExit(0)


def _read_loop(connection: socket.socket) -> None:
    reader = connection.makefile("r", encoding="utf-8")
    for line in reader:
        line = line.strip()
        if not line:
            continue
        _handle_safely(json.loads(line))


class Rpc:
    _instance: "Rpc | None" = None

    def __init__(self):
        Rpc._instance = self
        self.transports = [
            {"addr": "primary@example.com", "password": "primary-pass"},
            {"addr": "backup@example.com", "password": "backup-pass"},
        ]
        self.config = {"addr": "primary@example.com"}
        self.messages: dict[int, int] = {}
        self._message_id = 1000

    @classmethod
    def instance(cls) -> "Rpc":
        if cls._instance is None:
            raise RuntimeError("Rpc has not been started")
        return cls._instance

    # -- lifecycle ---------------------------------------------------------
    def start(self):
        global _socket, _control_thread
        address = os.environ.get("DCTEST_CONTROL")
        if not address:
            raise RuntimeError("DCTEST_CONTROL is not set")
        host, _, port = address.rpartition(":")
        _socket = socket.create_connection((host, int(port)), timeout=10)
        _control_thread = threading.Thread(target=_read_loop, args=(_socket,), name="dc-fake", daemon=True)
        _control_thread.start()
        return self

    def stop(self):
        global _socket
        with _send_lock:
            if _socket is not None:
                try:
                    _socket.close()
                finally:
                    _socket = None

    # -- config ------------------------------------------------------------
    def get_config(self, account_id, key):
        return self.config.get(key)

    def set_config(self, account_id, key, value):
        self.config[key] = value
        _emit({"type": "rpc", "method": "set_config", "key": key, "value": value})

    def next_message_id(self) -> int:
        self._message_id += 1
        return self._message_id

    def send_reaction(self, account_id, msg_id, reaction):
        _emit(
            {
                "type": "rpc",
                "method": "send_reaction",
                "msg_id": int(msg_id),
                "reaction": reaction,
            }
        )
        return self.next_message_id()

    # -- transports --------------------------------------------------------
    def list_transports(self, account_id):
        return [dict(transport) for transport in self.transports]

    def add_or_update_transport(self, account_id, transport):
        addr = transport["addr"]
        for existing in self.transports:
            if existing["addr"].lower() == addr.lower():
                existing.update(transport)
                break
        else:
            self.transports.append(dict(transport))
        _emit({"type": "rpc", "method": "add_or_update_transport", "addr": addr})

    def add_transport_from_qr(self, account_id, qr):
        self.add_or_update_transport(account_id, {"addr": "qr@example.com", "password": "qr"})
        _emit({"type": "rpc", "method": "add_transport_from_qr", "qr": qr})

    def delete_transport(self, account_id, addr):
        self.transports = [t for t in self.transports if t["addr"].lower() != str(addr).lower()]
        _emit({"type": "rpc", "method": "delete_transport", "addr": addr})

    # -- messages ----------------------------------------------------------
    def get_message(self, account_id, msg_id):
        return {"id": msg_id, "state": self.messages.get(int(msg_id), 24)}

    def resend_messages(self, account_id, msg_ids):
        for msg_id in msg_ids:
            self.messages[int(msg_id)] = 26
        _emit({"type": "rpc", "method": "resend_messages", "msg_ids": list(msg_ids)})

    def get_all_accounts(self):
        return [Account()]


class DeltaChat:
    def __init__(self, rpc: Rpc):
        self.rpc = rpc

    def get_all_accounts(self):
        return [Account()]


class Bot:
    def __init__(self, account, hooks):
        global _hooks
        _hooks = hooks
        self.account = account
        self._stop = threading.Event()
        _emit({"type": "ready"})

    def run_forever(self):
        self._stop.wait()

    def stop(self):
        self._stop.set()


from . import events  # noqa: E402  (re-exported as deltachat_rpc_client.events)
