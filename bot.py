import asyncio
import aiomqtt
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
from meshtastic.protobuf import mesh_pb2, mqtt_pb2, portnums_pb2
from deltachat_rpc_client import Rpc, DeltaChat, EventType, events, Bot
from contextlib import suppress
import threading
import logging
import ssl
from configparser import ConfigParser, NoSectionError
from typing import Dict, TypedDict
import base64
import os
from abc import ABC, abstractmethod
from meshtastic import BROADCAST_NUM
import random
import json
def xor_checksum(data: bytes) -> int:
    checksum: int = 0
    for char in data:
        checksum ^= char
    return checksum
class ConfigSet(TypedDict):
    host: str
    port: int
    username: str
    password: str
    root_topic: str
    channel: str
    userid: int
    keys: Dict
    chats: Dict

class MQTTConfig:
    def __init__(self):
        self.defaults()
        self.load_config()
        self.load_env()

    def defaults(self):
        self.config: ConfigSet = {
            "host": "mqtt.meshtastic.org",
            "port": 1883,
            "username": "meshdev",
            "password": "large4cats",
            "root_topic": "msh/US",
            "userid": 452664778,
            "admin_email": "",
            "keys": {},
            "chats": {}
        }

    def load_config(self):
        config = ConfigParser()
        with suppress(FileNotFoundError, NoSectionError):
            config.read("mqtt.conf")
            for key in self.config:
                if key == "keys" or key == "chats": continue
                value = config.get("mqtt", key)
                if isinstance(self.config[key], int):
                    value = int(value)
                if value:
                    self.config[key] = value
                self.config['keys'] = config['keys']
            for c in config['chats']:
              self.config['chats'][c] = config.get("chats",c)
    def load_env(self):
        for key in self.config:
            value = os.getenv(f"MQTT_{key.upper()}")
            if value:
                self.config[key] = value

    @property
    def userid(self) -> str:
        return "!%08x" % self.config["userid"]


    def publish_topic(self,channel) -> str:
        return f"{self.config['root_topic']}/2/e/{channel}/{self.userid}"

    def receive_topic(self,channel) -> str:
        return f"{self.config['root_topic']}/2/e/{channel}/#"
    @property
    def common_topic(self):
        return f"{self.config['root_topic']}/2/proto/#"
    @property
    def keys(self) -> Dict:
      keys = {}
      for c in self.config['keys']:
        keys[c] = base64.b64decode(self.config['keys'][c].encode("ascii"))
      return keys
    @property
    def chats(self) -> Dict:
      return self.config['chats']
    def encoded_channel(self,channel) -> int:
        key = self.config["keys"][channel].replace("-", "+").replace("_", "/")
        key_bytes = base64.b64decode(key.encode("utf-8"))
        h_key = xor_checksum(key_bytes)
        h_name = xor_checksum(channel.encode("utf-8"))
        return h_name ^ h_key

    @property
    def aiomqtt_config(self) -> Dict[str, str | int]:
        return {
            "hostname": self.config["host"],
            "port": self.config["port"],
            "username": self.config["username"],
            "password": self.config["password"],
        }


class MeshtasticMessage(ABC):
    type: portnums_pb2.PortNum.ValueType

    @abstractmethod
    def __init__(self, payload: bytes, config: MQTTConfig, channel_id):
        self.config = config
        self.message_id = self.generate_message_id()
        self.payload = payload
        self.channel_id = channel_id

    def generate_message_id(self) -> int:
        return random.getrandbits(32)

    def encrypt_packet(self, packet: mesh_pb2.MeshPacket) -> bytes:
        data_msg = mesh_pb2.Data()
        data_msg.portnum = self.type
        data_msg.payload = self.payload
        data_msg.bitfield = 1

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
            packet, "from", self.config.config["userid"]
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
    def __init__(self, payload: str | None = None, config: MQTTConfig | None = None, channel_id = None):
        self.type = portnums_pb2.TEXT_MESSAGE_APP
        if payload is not None or config is not None:
            super().__init__(payload.encode("utf-8"), config, channel_id)

    @classmethod
    def decode(cls, packet: mesh_pb2.MeshPacket) -> "MeshtasticTextMessage":
        obj = cls()
        cls.message_id = packet.id
        cls.text = packet.decoded.payload.decode("utf-8")
        return obj

hooks = events.HookCollection()
mqtt_client = None
account = None
rpc = None

config = MQTTConfig()
_message_failover_attempts = {}


@hooks.on(events.RawEvent)
def log_event(event):
    global account, rpc
    if event.kind == EventType.INFO:
        pass
    elif event.kind == EventType.WARNING:
        print(event.msg)
    elif event.kind == EventType.ERROR:
        print(event.msg)
    elif event.kind == EventType.MSG_FAILED:
        on_msg_failed(event)

def on_msg_failed(event):
    global account, rpc, _message_failover_attempts
    if account is None or rpc is None:
        return

    msg_id = getattr(event, 'msg_id', None)
    if not msg_id:
        return

    try:
        if len(_message_failover_attempts) > 1000:
            _message_failover_attempts.clear()

        state = _message_failover_attempts.get(msg_id)
        if state is None:
            state = {'count': 0, 'transports': set()}
            _message_failover_attempts[msg_id] = state

        if state['count'] >= 10:
            return

        state['count'] += 1

        try:
            msg_snapshot = rpc.get_message(account.id, msg_id)
            msg_state = msg_snapshot.get('state') if isinstance(msg_snapshot, dict) else getattr(msg_snapshot, 'state', None)
            if msg_state != 24:
                return
        except Exception:
            return

        try:
            transports = rpc.list_transports(account.id)
        except Exception:
            transports = []

        if len(transports) <= 1:
            return

        current_addr = rpc.get_config(account.id, "configured_addr") or rpc.get_config(account.id, "addr")
        if not current_addr:
            return

        current_idx = -1
        for idx, t in enumerate(transports):
            t_addr = t.get('addr') if isinstance(t, dict) else getattr(t, 'addr', None)
            if t_addr and t_addr.lower() == current_addr.lower():
                current_idx = idx
                break

        if current_idx == -1:
            current_idx = 0

        next_idx = (current_idx + 1) % len(transports)
        next_t = transports[next_idx]
        next_addr = next_t.get('addr') if isinstance(next_t, dict) else getattr(next_t, 'addr', None)

        if not next_addr or next_addr.lower() == current_addr.lower():
            return

        if next_addr.lower() in state['transports']:
            if len(state['transports']) >= len(transports):
                return

        state['transports'].add(current_addr.lower())

        delay = min(300, 5 * (2 ** (state['count'] - 1)))
        init_addr = current_addr

        def delayed_resend():
            try:
                rpc.set_config(account.id, "configured_addr", next_addr)
                import time
                time.sleep(1)
                rpc.resend_messages(account.id, [msg_id])
                
                start_time = time.time()
                delivered = False
                while time.time() - start_time < 10:
                    try:
                        raw_msg = rpc.get_message(account.id, msg_id)
                        if raw_msg:
                            m_state = raw_msg.get('state') if isinstance(raw_msg, dict) else getattr(raw_msg, 'state', None)
                            if m_state in (26, 28):
                                delivered = True
                                break
                            if m_state == 24:
                                break
                    except Exception:
                        pass
                    time.sleep(0.5)
            except Exception:
                pass
            finally:
                try:
                    rpc.set_config(account.id, "configured_addr", init_addr)
                except Exception:
                    pass

        import threading
        threading.Timer(delay, delayed_resend).start()

    except Exception as e:
        print(f"Failover error: {e}")


@hooks.on(events.NewMessage)
def new_message(event):
    global mqtt_client, account, rpc
    snapshot = event.message_snapshot
    sender_snapshot = snapshot.sender.get_snapshot()
    admin_email = config.config.get("admin_email", "")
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
            channel_id = None
            for c in config.chats:
                if int(config.chats[c]) == snapshot.chat.id:
                    channel_id = c
            print("Received bridge command")
            msg = snapshot.chat.send_message(text=f"This chat's id is {snapshot.chat.id} and meshtastic chat id is {channel_id}")
            print(msg)
            return

        # Admin Commands
        if cmd in ("/transports", "/addtransport", "/rmtransport", "/setprimary"):
            if not is_admin:
                snapshot.chat.send_message(text="❌ Only the bot administrator can use this command.")
                return

            if cmd == "/transports":
                try:
                    transports = rpc.list_transports(account.id)
                    current_addr = rpc.get_config(account.id, "configured_addr") or rpc.get_config(account.id, "addr")
                    reply = "🔌 **Mail Relays (Transports)**\n\n"
                    for t in transports:
                        addr = t.get('addr') if isinstance(t, dict) else getattr(t, 'addr', None)
                        mark = "✅ (Primary)" if addr and addr.lower() == current_addr.lower() else "🔄 (Backup)"
                        reply += f"{mark} `{addr}`\n"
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
                    rpc.remove_transport(account.id, addr)
                    snapshot.chat.send_message(text=f"✅ Transport `{addr}` removed.")
                except Exception as e:
                    snapshot.chat.send_message(text=f"❌ Failed: {e}")
                return

            elif cmd == "/setprimary":
                addr = text[len("/setprimary"):].strip()
                if not addr:
                    snapshot.chat.send_message(text="Usage: /setprimary user@example.com")
                    return
                try:
                    rpc.set_config(account.id, "configured_addr", addr)
                    snapshot.chat.send_message(text=f"✅ Primary set to `{addr}`.")
                except Exception as e:
                    snapshot.chat.send_message(text=f"❌ Failed: {e}")
                return
        
        # Ignore any other commands (do not bridge them)
        return

    # ── Bridging Logic ──
    channel_id = None
    for c in config.chats:
      if int(config.chats[c]) == snapshot.chat.id:
        channel_id = c
    if not channel_id: return
    if text == "": return
    sender_snapshot = snapshot.sender.get_snapshot()
    message = MeshtasticTextMessage(
        f"{sender_snapshot['display_name']}: {snapshot.text}", config, channel_id
    )
    asyncio.run(mqtt_client.publish(config.publish_topic(channel_id), bytes(message)))


class MeshtasticNodeInfoMessage(MeshtasticMessage):
    def __init__(self, payload: str | None = None, config: MQTTConfig | None = None, channel_id = None):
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
    def __init__(self, config: MQTTConfig):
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


        if getattr(service_envelope.packet, "from") == self.config.config["userid"]:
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
    def __init__(self, config: MQTTConfig, channel_id):
        self.type = portnums_pb2.NODEINFO_APP
        payload = mesh_pb2.User()
        payload.id = config.userid
        payload.short_name = "MAIL"
        payload.long_name = f"Project26 Mail"
        payload.hw_model = mesh_pb2.HardwareModel.PRIVATE_HW
        payload.is_unmessagable = True
        super().__init__(payload.SerializeToString(), config, channel_id)

async def subscribe_and_initial_publish(client, config):
    print(f"Subscribing to common topic {config.common_topic}")
    await client.subscribe(config.common_topic)
    for c in config.keys:
        topic = config.receive_topic(c)
        print(f"Subscribing to {c} {topic}")
        await client.subscribe(topic)
        message = MyNodeInfo(config, c)
        await client.publish(config.publish_topic(c), bytes(message))

async def main():
    nodes = {}
    try:
      with open("nodes.json",'r') as f: nodes = json.load(f)
    except:
      nodes = {}
    global mqtt_client, account, rpc
    rpc = Rpc()
    rpc.start()
    deltachat = DeltaChat(rpc)
    accounts = deltachat.get_all_accounts()
    account = accounts[0]
    chat = account.get_chat_by_id(13)
    bot = Bot(account, hooks)
    t = threading.Thread(target=bot.run_forever)
    bot_started = False
    while True:
      try:
        async with aiomqtt.Client(
          **config.aiomqtt_config, tls_context=ssl.create_default_context()
        ) as client:
          print("Connected to mqtt")
          mqtt_client = client
          print("Starting bot thread")
          if not bot_started:
            bot_started = True
            t.start()
          await subscribe_and_initial_publish(client,config)
          parser = MeshtasticMessageParser(config)
          async for message in client.messages:
            print("Parsing message")
            parsed_message = parser.parse_message(message.payload)
            envelope = mqtt_pb2.ServiceEnvelope()
            envelope.ParseFromString(message.payload)
            sender = getattr(envelope.packet, "from")
            if isinstance(parsed_message, MeshtasticTextMessage):
                print(f"Received text message: {parsed_message.text}")
                if not (envelope.channel_id in config.chats): continue
                print(nodes)
                print("!%08x" % sender)
                sender_name = nodes.get("!%08x" % sender,"%08x" % sender)
                account.get_chat_by_id(int(config.chats[envelope.channel_id])).send_message(
                        text=parsed_message.text, override_sender_name=sender_name
                    )
            elif isinstance(parsed_message, MeshtasticNodeInfoMessage):
                nodes[parsed_message.id] = parsed_message.long_name
                with open("nodes.json",'w') as f: json.dump(nodes,f)
                print(
                    f"Found new node {parsed_message.long_name} ({parsed_message.short_name}) with id {parsed_message.id}"
                )
            else:
               print("Parser returned none")
      except aiomqtt.exceptions.MqttCodeError as e:
        print(f"MQTT Error: {e}. Reconnecting in 5 seconds...")
        mqtt_client = None
        await asyncio.sleep(5)
      except Exception as e:
        print(f"Unexcepted error: {e}")
        await asyncio.sleep(5)
if __name__ == "__main__":
    asyncio.run(main())
