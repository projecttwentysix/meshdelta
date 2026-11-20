import argparse
import asyncio
import sqlite3
import sys
import aiomqtt
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
from meshtastic.protobuf import mesh_pb2, mqtt_pb2, portnums_pb2
from deltachat_rpc_client import Rpc, DeltaChat, EventType, events, Bot
from contextlib import suppress
import logging
import threading
import time
import ssl
from configparser import ConfigParser
from typing import Dict
import base64
import os
from abc import ABC, abstractmethod
from meshtastic import BROADCAST_NUM
import random
import json

# Meshtastic firmware drops or cuts text that does not fit one packet; 227 bytes is
# the byte budget per message. It is bytes, not characters (Cyrillic is 2 bytes per
# letter, an emoji is 4), so the truncation below works on bytes.
DEFAULT_MAX_TEXT_BYTES = 227
TRUNCATION_MARKER = "…"

# Firmware rejects phone-originated sends that are closer than ~2 seconds, so pace
# the outbound queue a little above that.
DEFAULT_MESSAGE_DELAY_SECONDS = 2.2
RECONNECT_INITIAL_SECONDS = 5.0
RECONNECT_MAX_SECONDS = 300.0

# After (re)connecting, a broker can hand over a burst of packets that were relayed
# while we were away. Such packets carry the gateway's rx_time; anything older than
# this many seconds is dropped during the first seconds after a connect, so a
# reconnect does not pour yesterday's traffic into Delta Chat.
DEFAULT_BACKLOG_SUPPRESS_SECONDS = 60.0
STARTUP_DRAIN_SECONDS = 15.0

# Where the dedupe table lives. It is a plain SQLite file next to nodes.json, so a
# restart does not re-bridge packets that are still inside the five-minute window.
SEEN_DB = "seen.sqlite3"


def xor_checksum(data: bytes) -> int:
    checksum: int = 0
    for char in data:
        checksum ^= char
    return checksum


def fit_utf8(text: str, limit: int = DEFAULT_MAX_TEXT_BYTES) -> str:
    """Cut `text` to at most `limit` UTF-8 bytes, ending with a marker.

    Meshtastic carries the text in one packet, so a message that is too long is
    simply lost (or silently shortened by the receiver). Count bytes rather than
    characters: a Cyrillic letter is two bytes, an emoji is four, so a naive
    `text[:limit]` still overflows. Decoding with `errors="ignore"` drops a
    half-cut code point instead of raising.
    """
    if limit <= 0:
        return ""
    encoded = text.encode("utf-8")
    if len(encoded) <= limit:
        return text
    budget = limit - len(TRUNCATION_MARKER.encode("utf-8"))
    if budget <= 0:
        return TRUNCATION_MARKER.encode("utf-8")[:limit].decode("utf-8", "ignore")
    return encoded[:budget].decode("utf-8", "ignore") + TRUNCATION_MARKER
DEFAULT_BROKER_NAME = "default"


BROKER_DEFAULTS: Dict[str, object] = {
    "host": "mqtt.meshtastic.org",
    "port": 1883,
    "username": "meshdev",
    "password": "large4cats",
    "root_topic": "msh/US",
    "userid": 452664778,
    "label": "",
}


def _conf_value(values: Dict[str, str], key: str, fallback):
    """Read one mqtt.conf value, treating an empty string as "not set"."""
    value = values.get(key)
    if value is None or str(value).strip() == "":
        return fallback
    return value


def _env_name(name: str) -> str:
    """Environment-variable-safe spelling of a broker name (`home-lab` -> `HOME_LAB`)."""
    return "".join(char if char.isalnum() else "_" for char in name).upper()


def _broker_names(parser: ConfigParser) -> list[str]:
    """Broker names from `[general] brokers`, defaulting to the legacy single broker."""
    if not parser.has_section("general"):
        return [DEFAULT_BROKER_NAME]
    raw = parser.get("general", "brokers", fallback="")
    names = [part.strip() for part in raw.replace("\n", ",").split(",") if part.strip()]
    return names or [DEFAULT_BROKER_NAME]


def _section_for(parser: ConfigParser, kind: str, name: str) -> str | None:
    """Find `[kind:name]`, falling back to the legacy unsuffixed section of the default broker."""
    namespaced = f"{kind}:{name}"
    if parser.has_section(namespaced):
        return namespaced
    if name == DEFAULT_BROKER_NAME and parser.has_section(kind):
        return kind
    return None


def _broker_values(parser: ConfigParser, name: str) -> Dict[str, str] | None:
    """Connection block of one broker, or None when it is not configured at all.

    The legacy single-broker section is `[mqtt]`, so the fallback is spelled out
    here instead of going through `_section_for`, whose legacy name equals its kind.
    """
    if parser.has_section(f"broker:{name}"):
        return {key: value for key, value in parser.items(f"broker:{name}")}
    if name == DEFAULT_BROKER_NAME and parser.has_section("mqtt"):
        return {key: value for key, value in parser.items("mqtt")}
    return None


def _channel_keys(parser: ConfigParser, name: str) -> Dict[str, str]:
    """Channel -> base64 key text for one broker (decoded later, by BrokerConfig)."""
    section = _section_for(parser, "keys", name)
    if section is None:
        return {}
    return {channel: value.strip() for channel, value in parser.items(section) if value.strip()}


def _channel_chats(parser: ConfigParser, name: str) -> Dict[str, int]:
    """Channel -> Delta Chat chat id for one broker."""
    section = _section_for(parser, "chats", name)
    if section is None:
        return {}
    chats: Dict[str, int] = {}
    for channel, value in parser.items(section):
        if not str(value).strip():
            continue
        try:
            chats[channel] = int(value)
        except (TypeError, ValueError):
            print(f"mqtt.conf: chat id for channel '{channel}' is not a number: {value!r}")
    return chats


class BrokerConfig:
    """One MQTT broker: where to connect, which topic root, who we are there, which channels.

    Everything that used to live on MQTTConfig and depends on the server (host, port,
    credentials, root topic, gateway id, channel keys, chat mapping) lives here now,
    because two brokers cannot share any of it.
    """

    def __init__(
        self,
        name: str,
        values: Dict[str, str],
        keys: Dict[str, str],
        chats: Dict[str, int],
    ) -> None:
        self.name = name
        self.host = str(_conf_value(values, "host", BROKER_DEFAULTS["host"]))
        self.port = int(_conf_value(values, "port", BROKER_DEFAULTS["port"]))
        self.username = str(_conf_value(values, "username", BROKER_DEFAULTS["username"]))
        self.password = str(_conf_value(values, "password", BROKER_DEFAULTS["password"]))
        self.root_topic = str(_conf_value(values, "root_topic", BROKER_DEFAULTS["root_topic"]))
        self.userid_number = int(_conf_value(values, "userid", BROKER_DEFAULTS["userid"]))
        self.label = str(_conf_value(values, "label", BROKER_DEFAULTS["label"]))
        self.admin_email = str(_conf_value(values, "admin_email", ""))
        self.max_text_bytes = int(_conf_value(values, "max_text_bytes", DEFAULT_MAX_TEXT_BYTES))
        self.message_delay_seconds = float(
            _conf_value(values, "message_delay_seconds", DEFAULT_MESSAGE_DELAY_SECONDS)
        )
        self.outbound_mode = str(_conf_value(values, "outbound_mode", "enabled")).strip().lower()
        if self.outbound_mode not in ("enabled", "listen_only"):
            print(f"mqtt.conf: broker '{name}': unknown outbound_mode {self.outbound_mode!r}; listening only")
            self.outbound_mode = "listen_only"
        self.backlog_suppress_seconds = float(
            _conf_value(values, "backlog_suppress_seconds", DEFAULT_BACKLOG_SUPPRESS_SECONDS)
        )
        self.lookup_node_info = str(
            _conf_value(values, "lookup_node_info", "true")
        ).strip().lower() not in ("0", "false", "no", "off")
        self.node_info_request_seconds = float(
            _conf_value(values, "node_info_request_seconds", 3600)
        )
        self._keys = dict(keys)
        self.chats = dict(chats)
        self._decoded_keys: Dict[str, bytes] = {}

    @property
    def userid(self) -> str:
        return "!%08x" % self.userid_number

    @property
    def keys(self) -> Dict[str, bytes]:
        """Channel key as bytes, decoded on first use."""
        if len(self._decoded_keys) != len(self._keys):
            self._decoded_keys = {
                channel: base64.b64decode(value.encode("ascii"))
                for channel, value in self._keys.items()
            }
        return self._decoded_keys

    def publish_topic(self, channel) -> str:
        return f"{self.root_topic}/2/e/{channel}/{self.userid}"

    def receive_topic(self, channel) -> str:
        return f"{self.root_topic}/2/e/{channel}/#"

    @property
    def common_topic(self) -> str:
        return f"{self.root_topic}/2/proto/#"

    def encoded_channel(self, channel) -> int:
        key = self._keys[channel].replace("-", "+").replace("_", "/")
        key_bytes = base64.b64decode(key.encode("utf-8"))
        h_key = xor_checksum(key_bytes)
        h_name = xor_checksum(channel.encode("utf-8"))
        return h_name ^ h_key

    @property
    def aiomqtt_config(self) -> Dict[str, str | int]:
        return {
            "hostname": self.host,
            "port": self.port,
            "username": self.username,
            "password": self.password,
        }

    def describe(self) -> str:
        """One-line, log-safe summary: never includes the password."""
        return (
            f"{self.name} ({self.host}:{self.port}, root {self.root_topic}, "
            f"{len(self._keys)} channel(s), {len(self.chats)} chat(s))"
        )


class MQTTConfig:
    """Every broker from `mqtt.conf`, plus the chat routing table derived from them."""

    def __init__(self):
        self.brokers: Dict[str, BrokerConfig] = {}
        self.general: Dict[str, str] = {}
        self.load_config()
        self.load_env()
        self.chat_routes: Dict[int, tuple[str, str]] = self._build_chat_routes()
        self.admin_email = self.general.get("admin_email") or self.default.admin_email

    @property
    def default(self) -> BrokerConfig:
        """The legacy `[mqtt]` broker, or the first configured one."""
        if DEFAULT_BROKER_NAME in self.brokers:
            return self.brokers[DEFAULT_BROKER_NAME]
        return next(iter(self.brokers.values()))

    def _build_chat_routes(self) -> Dict[int, tuple[str, str]]:
        """Delta Chat chat id -> (broker name, channel).

        Chat ids are unique per account, so one flat table is enough: a channel name
        may repeat across brokers, a chat id may not.
        """
        routes: Dict[int, tuple[str, str]] = {}
        for broker in self.brokers.values():
            for channel, chat_id in broker.chats.items():
                if chat_id in routes:
                    other_broker, other_channel = routes[chat_id]
                    print(
                        f"mqtt.conf: chat {chat_id} is mapped twice "
                        f"({other_broker}/{other_channel} and {broker.name}/{channel}); keeping the first"
                    )
                    continue
                routes[chat_id] = (broker.name, channel)
        return routes

    def load_config(self):
        """Parse `mqtt.conf`; a missing file means one broker with default settings."""
        parser = ConfigParser()
        with suppress(FileNotFoundError):
            parser.read("mqtt.conf")
        if parser.has_section("general"):
            self.general = {key: value for key, value in parser.items("general")}
        for name in _broker_names(parser):
            values = _broker_values(parser, name)
            if values is None:
                print(f"mqtt.conf: broker '{name}' is listed but has no [broker:{name}] section; skipping")
                continue
            self.brokers[name] = BrokerConfig(
                name,
                values,
                _channel_keys(parser, name),
                _channel_chats(parser, name),
            )
        if not self.brokers:
            self.brokers[DEFAULT_BROKER_NAME] = BrokerConfig(DEFAULT_BROKER_NAME, {}, {}, {})

    def load_env(self):
        """Environment overrides: `MQTT_HOST` for the legacy broker, `MQTT_<NAME>_HOST` for others."""
        casts = {
            "host": str,
            "port": int,
            "username": str,
            "password": str,
            "root_topic": str,
            "userid": int,
            "label": str,
            "admin_email": str,
            "max_text_bytes": int,
            "message_delay_seconds": float,
            "backlog_suppress_seconds": float,
            "outbound_mode": str,
            "node_info_request_seconds": float,
        }
        for name, broker in self.brokers.items():
            prefix = "MQTT_" if name == DEFAULT_BROKER_NAME else f"MQTT_{_env_name(name)}_"
            for key, cast in casts.items():
                raw = os.getenv(prefix + key.upper())
                if raw is None or raw.strip() == "":
                    continue
                try:
                    value = cast(raw)
                except ValueError:
                    print(f"environment: {prefix + key.upper()} is not a valid {cast.__name__}: {raw!r}")
                    continue
                if key == "userid":
                    broker.userid_number = value
                else:
                    setattr(broker, key, value)


class MeshtasticMessage(ABC):
    type: portnums_pb2.PortNum.ValueType

    @abstractmethod
    def __init__(self, payload: bytes, config: BrokerConfig, channel_id):
        self.config = config
        self.message_id = self.generate_message_id()
        self.payload = payload
        self.channel_id = channel_id

    def generate_message_id(self) -> int:
        return random.getrandbits(32)

    def decorate_data(self, data_msg: mesh_pb2.Data) -> None:
        """Hook for subclasses that need extra Data flags (see NodeInfoRequest)."""

    def encrypt_packet(self, packet: mesh_pb2.MeshPacket) -> bytes:
        data_msg = mesh_pb2.Data()
        data_msg.portnum = self.type
        data_msg.payload = self.payload
        data_msg.bitfield = 1
        self.decorate_data(data_msg)

        nonce_packet_id = packet.id.to_bytes(8, "little")
        nonce_from_node = getattr(packet, "from").to_bytes(8, "little")
        nonce = nonce_packet_id + nonce_from_node
        encryptor = Cipher(
            algorithms.AES(self.config.keys[self.channel_id]), modes.CTR(nonce), backend=default_backend()
        ).encryptor()
        return encryptor.update(data_msg.SerializeToString()) + encryptor.finalize()

    def packet(self) -> mesh_pb2.MeshPacket:
        packet = mesh_pb2.MeshPacket()
        packet.id = self.message_id
        setattr(
            packet, "from", self.config.userid_number
        )
        packet.to = BROADCAST_NUM
        packet.want_ack = False
        packet.channel = self.config.encoded_channel(self.channel_id)
        packet.hop_limit = 3
        packet.hop_start = 3
        packet.encrypted = self.encrypt_packet(packet)
        return packet

    def service_envelope(self, packet: mesh_pb2.MeshPacket) -> mqtt_pb2.ServiceEnvelope:
        envelope = mqtt_pb2.ServiceEnvelope()
        envelope.packet.CopyFrom(packet)
        envelope.channel_id = self.channel_id
        envelope.gateway_id = self.config.userid
        return envelope

    def __bytes__(self) -> bytes:
        return self.service_envelope(self.packet()).SerializeToString()


class MeshtasticTextMessage(MeshtasticMessage):
    def __init__(
        self,
        payload: str | None = None,
        config: BrokerConfig | None = None,
        channel_id=None,
        *,
        reply_id: int = 0,
        emoji: bool = False,
    ):
        self.type = portnums_pb2.TEXT_MESSAGE_APP
        # `reply_id` is the mesh packet this message answers or reacts to; `emoji`
        # marks a tapback, where the payload is the emoji itself (see mesh.proto).
        self.reply_id = reply_id
        self.emoji = emoji
        if payload is not None or config is not None:
            super().__init__(payload.encode("utf-8"), config, channel_id)

    def decorate_data(self, data_msg: mesh_pb2.Data) -> None:
        if self.reply_id:
            data_msg.reply_id = self.reply_id
        if self.emoji:
            data_msg.emoji = 1

    @classmethod
    def decode(cls, packet: mesh_pb2.MeshPacket) -> "MeshtasticTextMessage":
        obj = cls()
        obj.message_id = packet.id
        obj.text = packet.decoded.payload.decode("utf-8", "replace")
        obj.reply_id = packet.decoded.reply_id
        obj.emoji = bool(packet.decoded.emoji)
        return obj

hooks = events.HookCollection()
account = None
rpc = None

config = MQTTConfig()
nodes: Dict[str, str] = {}
broker_runtimes: Dict[str, "BrokerRuntime"] = {}
messages: "MessageMap | None" = None


@hooks.on(events.RawEvent)
def log_event(event):
    global account, rpc
    if event.kind == EventType.INFO:
        pass
    elif event.kind == EventType.WARNING:
        print(event.msg)
    elif event.kind == EventType.ERROR:
        print(event.msg)
    elif event.kind in (EventType.INCOMING_REACTION, EventType.REACTIONS_CHANGED):
        on_reaction(event)

def on_reaction(event) -> None:
    """Relay a Delta Chat reaction to the mesh as a tapback on the original packet."""
    if messages is None or account is None:
        return

    msg_id = getattr(event, "msg_id", None)
    reaction = getattr(event, "reaction", None)
    if reaction is None:
        quoted = getattr(event, "msg", None)
        reaction = getattr(quoted, "reaction", None) if quoted is not None else None
    if msg_id is None or reaction is None:
        return

    mesh_id = messages.mesh_for_dc(msg_id)
    chat_id = messages.chat_for_dc(msg_id)
    if mesh_id is None or chat_id is None:
        print(f"DC reaction on message {msg_id}: no mesh packet known; dropping")
        return

    route = config.chat_routes.get(chat_id)
    runtime = broker_runtimes.get(route[0]) if route else None
    if runtime is None:
        return

    message = MeshtasticTextMessage(
        reaction, runtime.broker, route[1], reply_id=mesh_id, emoji=True
    )
    runtime.publish(runtime.broker.publish_topic(route[1]), bytes(message))


@hooks.on(events.NewMessage)
def new_message(event):
    global account, rpc
    snapshot = event.message_snapshot
    sender_snapshot = snapshot.sender.get_snapshot()
    admin_email = config.admin_email
    sender_addr = sender_snapshot.get("addr", "") or sender_snapshot.get("address", "")
    is_admin = bool(admin_email) and sender_addr.lower() == admin_email.lower()
    
    text = (snapshot.text or "").strip()
    
    # ── Command Handler ──
    if text.startswith("/"):
        print(f"DEBUG COMMAND: sender_addr={sender_addr}, admin_email={admin_email}, sender_snapshot={sender_snapshot}")
        parts = text.split()
        cmd = parts[0].lower()
        
        # Public Commands
        if cmd == "/bridge":
            route = config.chat_routes.get(snapshot.chat.id)
            print("Received bridge command")
            if route is None:
                snapshot.chat.send_message(
                    text=f"This chat's id is {snapshot.chat.id} and it is not bridged to any channel"
                )
                return
            broker_name, channel_id = route
            suffix = f" on broker {broker_name}" if len(config.brokers) > 1 else ""
            snapshot.chat.send_message(
                text=f"This chat's id is {snapshot.chat.id} and meshtastic chat id is {channel_id}{suffix}"
            )
            return

        # Admin Commands
        if cmd in ("/transports", "/addtransport", "/rmtransport"):
            if not is_admin:
                snapshot.chat.send_message(text="❌ Only the bot administrator can use this command.")
                return

            if cmd == "/transports":
                try:
                    transports = rpc.list_transports(account.id)
                    reply = "🔌 **Mail Relays (Transports)**\n\n"
                    for t in transports:
                        addr = t.get('addr') if isinstance(t, dict) else getattr(t, 'addr', None)
                        reply += f"• `{addr}`\n"
                    reply += "\nRelays are picked automatically; there is no primary to set."
                    snapshot.chat.send_message(text=reply)
                except Exception as e:
                    snapshot.chat.send_message(text=f"❌ Failed to list transports: {e}")
                return
                
            elif cmd == "/addtransport":
                payload = text[len("/addtransport"):].strip()
                if not payload:
                    snapshot.chat.send_message(text="Usage:\n/addtransport user@example.com password123")
                    return
                try:
                    if payload.startswith("DCACCOUNT:"):
                        rpc.add_transport_from_qr(account.id, payload)
                    else:
                        creds = payload.split(None, 1)
                        if len(creds) < 2:
                            snapshot.chat.send_message(text="❌ Provide both address and password.")
                            return
                        rpc.add_or_update_transport(account.id, {"addr": creds[0], "password": creds[1]})
                    snapshot.chat.send_message(text="✅ Transport added.")
                except Exception as e:
                    snapshot.chat.send_message(text=f"❌ Failed: {e}")
                return
                
            elif cmd == "/rmtransport":
                addr = text[len("/rmtransport"):].strip()
                if not addr:
                    snapshot.chat.send_message(text="Usage: /rmtransport user@example.com")
                    return
                try:
                    rpc.delete_transport(account.id, addr)
                    snapshot.chat.send_message(text=f"✅ Transport `{addr}` removed.")
                except Exception as e:
                    snapshot.chat.send_message(text=f"❌ Failed: {e}")
                return

        # Ignore any other commands (do not bridge them)
        return

    # ── Bridging Logic ──
    if text == "":
        return
    route = config.chat_routes.get(snapshot.chat.id)
    if route is None:
        return
    broker_name, channel_id = route
    runtime = broker_runtimes.get(broker_name)
    if runtime is None:
        print(f"No runtime for broker {broker_name}; dropping message for chat {snapshot.chat.id}")
        return
    sender_snapshot = snapshot.sender.get_snapshot()
    broker = runtime.broker
    quoted_msg = getattr(snapshot, "quote", None)
    quoted_mesh = None
    if messages is not None and quoted_msg is not None:
        quoted_mesh = messages.mesh_for_dc(getattr(quoted_msg, "id", 0))
    message = MeshtasticTextMessage(
        fit_utf8(f"{sender_snapshot['display_name']}: {snapshot.text}", broker.max_text_bytes),
        broker,
        channel_id,
        reply_id=quoted_mesh or 0,
    )
    if runtime.publish(broker.publish_topic(channel_id), bytes(message)) and messages is not None:
        messages.remember(message.message_id, snapshot.id, snapshot.chat.id)


class MeshtasticNodeInfoMessage(MeshtasticMessage):
    def __init__(self, payload: str | None = None, config: BrokerConfig | None = None, channel_id = None):
        self.type = portnums_pb2.NODEINFO_APP
        if payload is not None or config is not None:
            super().__init__(payload.encode("utf8"), config)

    @classmethod
    def decode(cls, packet: mesh_pb2.MeshPacket) -> "MeshtasticNodeInfo":
        obj = cls()
        user = mesh_pb2.User()
        user.ParseFromString(packet.decoded.payload)
        obj.id = user.id
        obj.short_name = user.short_name
        obj.long_name = user.long_name
        return obj

class MeshtasticMessageParser:
    def __init__(self, config: BrokerConfig):
        self.config = config

    def parse_message(self, message: bytes) -> MeshtasticMessage | None:
        print("Parser called")
        if len(message) > mesh_pb2.Constants.DATA_PAYLOAD_LEN:
            print(
                f"Message too long to be a Meshtastic message ({len(message)} bytes)"
            )
            return None

        try:
            service_envelope = mqtt_pb2.ServiceEnvelope()
            service_envelope.ParseFromString(message)
        except Exception:
            print(f"Failed to parse service envelope")
            return None


        if getattr(service_envelope.packet, "from") == self.config.userid_number:
            print(f"Ignoring message from self")
            return None

        print(f"Received message from {getattr(service_envelope.packet, 'from')}")
        if service_envelope.packet.HasField(
            "encrypted"
        ) and not service_envelope.packet.HasField("decoded"):
            try:
                self.decrypt_packet(service_envelope.packet,self.config.keys[service_envelope.channel_id])
            except Exception:
                print(f"Failed to decrypt packet")
                return None

        if service_envelope.packet.decoded.portnum == portnums_pb2.TEXT_MESSAGE_APP:
            print("Decoded as text")
            return MeshtasticTextMessage.decode(service_envelope.packet)
        elif service_envelope.packet.decoded.portnum == portnums_pb2.NODEINFO_APP:
            print("Decoded as nodeinfo")
            return MeshtasticNodeInfoMessage.decode(service_envelope.packet)
        else:
            print(
            f"Unknown message type: {service_envelope.packet.decoded.portnum}"
            )
        return None

    def decrypt_packet(self, packet: mesh_pb2.MeshPacket, key: bytes):
        nonce_packet_id = getattr(packet, "id").to_bytes(8, "little")
        nonce_from_node = getattr(packet, "from").to_bytes(8, "little")
        nonce = nonce_packet_id + nonce_from_node
        decryptor = Cipher(
            algorithms.AES(key), modes.CTR(nonce), backend=default_backend()
        ).decryptor()
        decrypted_bytes = (
            decryptor.update(getattr(packet, "encrypted")) + decryptor.finalize()
        )

        data = mesh_pb2.Data()
        data.ParseFromString(decrypted_bytes)
        packet.decoded.CopyFrom(data)


class MyNodeInfo(MeshtasticMessage):
    def __init__(self, config: BrokerConfig, channel_id):
        self.type = portnums_pb2.NODEINFO_APP
        payload = mesh_pb2.User()
        payload.id = config.userid
        payload.short_name = "MAIL"
        payload.long_name = node_label(config)
        payload.hw_model = mesh_pb2.HardwareModel.PRIVATE_HW
        payload.is_unmessagable = True
        super().__init__(payload.SerializeToString(), config, channel_id)


class NodeInfoRequest(MyNodeInfo):
    """Ask one specific node to answer with its user info.

    This is what the phone app does when you press "fetch user info": a NODEINFO_APP
    packet addressed to the node with `want_response` set. The firmware replies with
    its user info, but throttles itself (10 minutes between info sends, and it
    suppresses replies to a requester it heard within 12 hours), so the caller must
    rate-limit as well and treat a missing reply as normal.
    """

    def __init__(self, target: int, config: BrokerConfig, channel_id):
        super().__init__(config, channel_id)
        self.target = target

    def packet(self) -> mesh_pb2.MeshPacket:
        packet = super().packet()
        packet.to = self.target
        return packet

    def decorate_data(self, data_msg: mesh_pb2.Data) -> None:
        data_msg.want_response = True


def node_label(broker: BrokerConfig) -> str:
    """Long name we announce on this broker, so nodes can tell the bridges apart."""
    if broker.label:
        return broker.label
    if broker.name == DEFAULT_BROKER_NAME:
        return "Project26 Mail"
    return f"Project26 Mail ({broker.name})"


class RecentPackets:
    """Remembers recently bridged packets so several brokers cannot duplicate them.

    A Meshtastic packet is relayed by every gateway that hears it, so the same
    `(from, id)` can arrive on two brokers seconds apart. This collapses those
    copies before they reach Delta Chat.

    With a `path` the table lives in SQLite, so a bot restart inside the five-minute
    window does not re-bridge packets it has already delivered.
    """

    def __init__(self, ttl_seconds: float = 300.0, limit: int = 4096, path: str | None = None):
        self.ttl = ttl_seconds
        self.limit = limit
        self._seen: Dict[tuple[int, int], float] = {}
        self._last_prune = 0.0
        self._db: sqlite3.Connection | None = None
        if path:
            try:
                self._db = sqlite3.connect(path, check_same_thread=False)
                self._db.execute(
                    "CREATE TABLE IF NOT EXISTS seen ("
                    " sender INTEGER NOT NULL, packet_id INTEGER NOT NULL,"
                    " seen_at REAL NOT NULL, PRIMARY KEY (sender, packet_id))"
                )
                self._db.commit()
            except Exception as error:
                print(f"dedupe: cannot use {path} ({error}); falling back to memory")
                self._db = None

    def first_seen(self, from_id: int, packet_id: int) -> bool:
        """True the first time this packet is handled, False for any repeat."""
        if self._db is not None:
            return self._first_seen_db(from_id, packet_id)

        now = time.monotonic()
        if now - self._last_prune > 30:
            self._prune(now)
            self._last_prune = now
        key = (from_id, packet_id)
        if key in self._seen:
            return False
        self._seen[key] = now
        if len(self._seen) > self.limit:
            self._prune(now, force=True)
        return True

    def _first_seen_db(self, from_id: int, packet_id: int) -> bool:
        now = time.time()
        try:
            cursor = self._db.execute(
                "INSERT OR IGNORE INTO seen (sender, packet_id, seen_at) VALUES (?, ?, ?)",
                (from_id, packet_id, now),
            )
            fresh = cursor.rowcount > 0
            if not fresh:
                row = self._db.execute(
                    "SELECT seen_at FROM seen WHERE sender = ? AND packet_id = ?",
                    (from_id, packet_id),
                ).fetchone()
                if row and now - row[0] <= self.ttl:
                    self._db.commit()
                    return False
                self._db.execute(
                    "UPDATE seen SET seen_at = ? WHERE sender = ? AND packet_id = ?",
                    (now, from_id, packet_id),
                )
            if now - self._last_prune > 30:
                self._db.execute("DELETE FROM seen WHERE seen_at < ?", (now - self.ttl,))
                self._last_prune = now
            self._db.commit()
            return True
        except Exception as error:
            print(f"dedupe: database error ({error}); falling back to memory for this packet")
            self._db = None
            return True

    def _prune(self, now: float, force: bool = False) -> None:
        for key in [key for key, stamp in self._seen.items() if now - stamp > self.ttl]:
            del self._seen[key]
        if force and len(self._seen) > self.limit:
            oldest = sorted(self._seen.items(), key=lambda item: item[1])
            for key, _ in oldest[: len(self._seen) - self.limit]:
                del self._seen[key]


class MessageMap:
    """Which Delta Chat message corresponds to which Meshtastic packet id.

    Reactions and replies address a specific message by id, so bridging them needs a
    table that survives a restart: `seen.sqlite3` already exists, this is a second
    table in the same file.
    """

    def __init__(self, path: str):
        self._db = sqlite3.connect(path, check_same_thread=False)
        self._db.execute(
            "CREATE TABLE IF NOT EXISTS bridged ("
            " mesh_id INTEGER PRIMARY KEY, dc_msg_id INTEGER NOT NULL,"
            " chat_id INTEGER NOT NULL, seen_at REAL NOT NULL)"
        )
        self._db.execute("CREATE INDEX IF NOT EXISTS bridged_dc ON bridged (dc_msg_id)")
        self._db.commit()

    def remember(self, mesh_id: int, dc_msg_id: int, chat_id: int) -> None:
        self._db.execute(
            "INSERT OR REPLACE INTO bridged (mesh_id, dc_msg_id, chat_id, seen_at)"
            " VALUES (?, ?, ?, ?)",
            (mesh_id, dc_msg_id, chat_id, time.time()),
        )
        self._db.commit()

    def dc_for_mesh(self, mesh_id: int) -> int | None:
        row = self._db.execute(
            "SELECT dc_msg_id FROM bridged WHERE mesh_id = ?", (mesh_id,)
        ).fetchone()
        return int(row[0]) if row else None

    def mesh_for_dc(self, dc_msg_id: int) -> int | None:
        row = self._db.execute(
            "SELECT mesh_id FROM bridged WHERE dc_msg_id = ?", (dc_msg_id,)
        ).fetchone()
        return int(row[0]) if row else None

    def chat_for_dc(self, dc_msg_id: int) -> int | None:
        row = self._db.execute(
            "SELECT chat_id FROM bridged WHERE dc_msg_id = ?", (dc_msg_id,)
        ).fetchone()
        return int(row[0]) if row else None


class BrokerRuntime:
    """One broker's live connection: its own reconnect loop, and the publish path.

    Every broker runs as its own task, so a broker that is down or flapping costs
    the others nothing.
    """

    def __init__(self, broker: BrokerConfig):
        self.broker = broker
        self.client: aiomqtt.Client | None = None
        self.loop: asyncio.AbstractEventLoop | None = None
        self.connected = False
        self._publish_lock = threading.Lock()
        self._last_publish = 0.0
        self.connected_at = 0.0
        self._info_requests: Dict[int, float] = {}

    def publish(self, topic: str, payload: bytes) -> bool:
        """Publish from the Delta Chat thread; False when this broker is not connected.

        The previous code called `asyncio.run()` for every outgoing message, which
        wraps the client in a brand-new event loop while it is owned by another one.
        That only works while nothing else is in flight.
        """
        if self.broker.outbound_mode == "listen_only":
            print(f"MQTT {self.broker.name}: listen-only, not sending to {topic}")
            return False

        client = self.client
        loop = self.loop
        if not self.connected or client is None or loop is None:
            print(f"MQTT {self.broker.name}: not connected, dropping message for {topic}")
            return False

        with self._publish_lock:
            delay = self.broker.message_delay_seconds
            if delay > 0:
                wait = delay - (time.monotonic() - self._last_publish)
                if wait > 0:
                    time.sleep(wait)
            try:
                pending = asyncio.run_coroutine_threadsafe(client.publish(topic, payload), loop)
                pending.result(timeout=15)
                return True
            except Exception as error:
                print(f"MQTT {self.broker.name}: publish failed: {error}")
                return False
            finally:
                self._last_publish = time.monotonic()

    async def request_node_info(self, node_id: int, channel_id) -> bool:
        """Ask a node for its user info, at most once per `node_info_request_seconds`.

        Runs inside the MQTT loop: publish through the client directly instead of
        `publish()`, which would block the very loop it waits on.
        """
        if not self.broker.lookup_node_info or self.client is None:
            return False
        now = time.monotonic()
        last = self._info_requests.get(node_id, 0.0)
        if now - last < self.broker.node_info_request_seconds:
            return False
        self._info_requests[node_id] = now
        try:
            message = NodeInfoRequest(node_id, self.broker, channel_id)
            await self.client.publish(self.broker.publish_topic(channel_id), bytes(message))
            print(f"MQTT {self.broker.name}: asked !{node_id:08x} for its user info")
            return True
        except Exception as error:
            print(f"MQTT {self.broker.name}: node info request failed: {error}")
            return False

    async def run(self, seen: RecentPackets) -> None:
        broker = self.broker
        self.loop = asyncio.get_running_loop()
        backoff = RECONNECT_INITIAL_SECONDS
        while True:
            try:
                async with aiomqtt.Client(
                    **broker.aiomqtt_config, tls_context=ssl.create_default_context()
                ) as client:
                    print(f"MQTT {broker.describe()}: connected")
                    self.client = client
                    self.connected = True
                    self.connected_at = time.time()
                    backoff = RECONNECT_INITIAL_SECONDS
                    await subscribe_and_initial_publish(client, broker)
                    async for message in client.messages:
                        await handle_incoming(
                            broker, message.payload, seen, self.connected_at, self
                        )
            except asyncio.CancelledError:
                raise
            except aiomqtt.exceptions.MqttCodeError as error:
                print(f"MQTT {broker.name}: {error}; reconnecting in {backoff:.0f} seconds")
            except Exception as error:
                print(f"MQTT {broker.name}: unexpected error: {error}; reconnecting in {backoff:.0f} seconds")
            finally:
                self.connected = False
                self.client = None
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, RECONNECT_MAX_SECONDS)


def is_backlogged(broker: BrokerConfig, packet: mesh_pb2.MeshPacket, connected_at: float) -> bool:
    """True for an old packet that belongs to the burst right after a connect.

    Only the first `STARTUP_DRAIN_SECONDS` after a reconnect are filtered, and only
    packets that carry `rx_time` (a real gateway sets it; synthetic ones may not).
    A packet with no timestamp is never dropped on a guess.
    """
    if broker.backlog_suppress_seconds <= 0 or connected_at <= 0:
        return False
    if time.time() - connected_at > STARTUP_DRAIN_SECONDS:
        return False
    rx_time = int(getattr(packet, "rx_time", 0) or 0)
    if rx_time <= 0:
        return False
    return time.time() - rx_time > broker.backlog_suppress_seconds


async def handle_incoming(broker: BrokerConfig, payload: bytes, seen: RecentPackets,
                          connected_at: float = 0.0, runtime: "BrokerRuntime | None" = None) -> None:
    """Turn one MQTT message into a Delta Chat post, if this broker maps its channel."""
    envelope = mqtt_pb2.ServiceEnvelope()
    try:
        envelope.ParseFromString(payload)
    except Exception:
        print(f"MQTT {broker.name}: payload is not a ServiceEnvelope; ignoring")
        return
    packet = envelope.packet
    sender = getattr(packet, "from")
    if sender == broker.userid_number:
        return
    if is_backlogged(broker, packet, connected_at):
        print(f"MQTT {broker.name}: packet {sender}/{packet.id} is older than the backlog window; ignoring")
        return
    if not seen.first_seen(sender, packet.id):
        print(f"MQTT {broker.name}: duplicate packet {sender}/{packet.id}; ignoring")
        return

    parsed = MeshtasticMessageParser(broker).parse_message(payload)
    if isinstance(parsed, MeshtasticTextMessage):
        chat_id = broker.chats.get(envelope.channel_id)
        if chat_id is None:
            return
        if parsed.emoji:
            target = messages.dc_for_mesh(parsed.reply_id) if messages else None
            if target is None:
                print(
                    f"MQTT {broker.name}: reaction {parsed.text!r} to packet {parsed.reply_id} "
                    "is not known here; dropping it"
                )
                return
            try:
                rpc.send_reaction(account.id, target, parsed.text)
            except Exception as error:
                print(f"MQTT {broker.name}: could not deliver reaction: {error}")
            return
        sender_key = "!%08x" % sender
        sender_name = nodes.get(sender_key)
        if sender_name is None:
            # The mesh only announces names periodically, and the firmware throttles
            # replies, so ask once and send this message with the short fallback.
            sender_name = "%08x" % sender
            if runtime is not None:
                await runtime.request_node_info(sender, envelope.channel_id)
        quoted = messages.dc_for_mesh(parsed.reply_id) if messages and parsed.reply_id else None
        sent = account.get_chat_by_id(chat_id).send_message(
            text=parsed.text, override_sender_name=sender_name, quoted_msg=quoted
        )
        if messages is not None and sent is not None and getattr(sent, "id", None):
            messages.remember(packet.id, sent.id, chat_id)
    elif isinstance(parsed, MeshtasticNodeInfoMessage):
        update_nodes(parsed.id, parsed.long_name)
        print(
            f"Found new node {parsed.long_name} ({parsed.short_name}) with id {parsed.id} via {broker.name}"
        )


def load_nodes() -> None:
    """Read the sender-name cache; a missing or corrupt file simply starts empty."""
    try:
        with open("nodes.json", "r") as handle:
            loaded = json.load(handle)
        if isinstance(loaded, dict):
            nodes.update(loaded)
    except Exception:
        pass


def update_nodes(node_id: str, long_name: str) -> None:
    """Remember a node name and persist the map without ever leaving a half-written file."""
    nodes[node_id] = long_name
    temporary = "nodes.json.tmp"
    with open(temporary, "w") as handle:
        json.dump(nodes, handle)
    os.replace(temporary, "nodes.json")


async def subscribe_and_initial_publish(client, broker: BrokerConfig) -> None:
    print(f"MQTT {broker.name}: subscribing to common topic {broker.common_topic}")
    await client.subscribe(broker.common_topic)
    for c in broker.keys:
        topic = broker.receive_topic(c)
        print(f"MQTT {broker.name}: subscribing to {c} {topic}")
        await client.subscribe(topic)
        message = MyNodeInfo(broker, c)
        await client.publish(broker.publish_topic(c), bytes(message))


async def main():
    load_nodes()
    global account, rpc
    rpc = Rpc()
    rpc.start()
    deltachat = DeltaChat(rpc)
    accounts = deltachat.get_all_accounts()
    account = accounts[0]
    bot = Bot(account, hooks)
    threading.Thread(target=bot.run_forever, daemon=True).start()

    for name, broker in config.brokers.items():
        print(f"Broker {name}: {broker.describe()}")
        broker_runtimes[name] = BrokerRuntime(broker)
    if len(config.brokers) > 1:
        for chat_id, (broker_name, channel) in config.chat_routes.items():
            print(f"Chat {chat_id} <-> {broker_name}/{channel}")

    seen = RecentPackets(path=SEEN_DB)
    global messages
    messages = MessageMap(SEEN_DB)
    await asyncio.gather(*(runtime.run(seen) for runtime in broker_runtimes.values()))


def check_config() -> int:
    """Validate `mqtt.conf` without touching the network; returns a shell exit code.

    Catches the mistakes that otherwise surface as silence at runtime: a key that is
    not base64, a chat mapped to a channel without a key, a userid that is not a
    32-bit node number.
    """
    problems: list[str] = []
    print(f"brokers: {len(config.brokers)}")

    for name, broker in config.brokers.items():
        print(
            f"\n[{name}] {broker.host}:{broker.port} root={broker.root_topic} "
            f"userid={broker.userid} outbound={broker.outbound_mode}"
        )
        if not 1 <= broker.userid_number <= 0xFFFFFFFF:
            problems.append(f"{name}: userid {broker.userid_number} is not a 32-bit node number")
        if broker.message_delay_seconds < 0:
            problems.append(f"{name}: message_delay_seconds must not be negative")
        if broker.max_text_bytes <= 0:
            problems.append(f"{name}: max_text_bytes must be positive")
        if broker.backlog_suppress_seconds < 0:
            problems.append(f"{name}: backlog_suppress_seconds must not be negative")

        try:
            keys = broker.keys
        except Exception as error:
            problems.append(f"{name}: a channel key is not valid base64 ({error})")
            keys = {}
        for channel, key in keys.items():
            if len(key) not in (16, 32):
                problems.append(
                    f"{name}/{channel}: channel key is {len(key)} bytes, expected 16 or 32"
                )
        for channel, chat_id in broker.chats.items():
            if channel not in keys:
                problems.append(f"{name}/{channel}: chat {chat_id} has no channel key")
            if chat_id <= 0:
                problems.append(f"{name}/{channel}: chat id {chat_id} is not a Delta Chat chat id")

        print(f"  channels: {', '.join(sorted(keys)) or 'none'}")
        chats = ", ".join(f"{channel}={chat_id}" for channel, chat_id in broker.chats.items())
        print(f"  chats: {chats or 'none'}")

    print(f"\nroutes: {len(config.chat_routes)}")
    for chat_id, (broker_name, channel) in sorted(config.chat_routes.items()):
        print(f"  chat {chat_id} <-> {broker_name}/{channel}")

    if problems:
        print("\nproblems:")
        for problem in problems:
            print(f"  - {problem}")
        return 1

    print("\nok")
    return 0


def cli() -> int:
    parser = argparse.ArgumentParser(description="Meshtastic <-> Delta Chat bridge")
    parser.add_argument("--check", action="store_true", help="validate mqtt.conf and exit")
    arguments = parser.parse_args()
    if arguments.check:
        return check_config()
    asyncio.run(main())
    return 0


if __name__ == "__main__":
    sys.exit(cli())
