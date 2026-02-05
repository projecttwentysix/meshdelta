import asyncio
import aiomqtt
from meshage.config import MQTTConfig
from meshage.messages import (
    MeshtasticNodeInfoMessage,
    MeshtasticTextMessage,
    MeshtasticMessage,
)
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
from meshtastic.protobuf import mesh_pb2, mqtt_pb2, portnums_pb2
from deltachat_rpc_client import Rpc, DeltaChat, EventType, events, Bot
import threading
import logging
import ssl

hooks = events.HookCollection()
mqtt_client = None
config = MQTTConfig()


@hooks.on(events.RawEvent)
def log_event(event):
    if event.kind == EventType.INFO:
        pass
    elif event.kind == EventType.WARNING:
        print(event.msg)
    elif event.kind == EventType.ERROR:
        print(event.msg)


@hooks.on(events.NewMessage)
def new_message(event):
    global mqtt_client
    snapshot = event.message_snapshot
    if snapshot.chat.id != 13:
        return
    sender_snapshot = snapshot.sender.get_snapshot()
    if snapshot.text == "": return
    message = MeshtasticTextMessage(
        f"{sender_snapshot['display_name']}: {snapshot.text}", config
    )
    asyncio.run(mqtt_client.publish(config.publish_topic, bytes(message)))


class MeshtasticNodeInfoMessage(MeshtasticMessage):
    def __init__():
        self.type = portnums_pb2.NODEINFO_APP
        if payload is not None or config is not None:
            super().__init__(payload.encode("utf8"), config)

    @classmethod
    def decode(cls, packet: mesh_pb2.MeshPacket) -> "MeshtasticNodeInfo":
        obj = cls()
        cls.message_id = packet.id
        cls.short_name = packet.short_name
        cls.long_name = packet.long_name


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

        print(
            f"Received message from {getattr(service_envelope.packet, 'from')}"
        )

        if service_envelope.packet.HasField(
            "encrypted"
        ) and not service_envelope.packet.HasField("decoded"):
            try:
                self.decrypt_packet(service_envelope.packet)
            except Exception:
                logging.exception(f"Failed to decrypt packet")
                return None

        if service_envelope.packet.decoded.portnum == portnums_pb2.TEXT_MESSAGE_APP:
            return MeshtasticTextMessage.decode(service_envelope.packet)
        elif service_envelope.packet.decoded.portnum == portnums_pb2.NODEINFO_APP:
            return MeshtasticNodeInfo.decode(service_envelope.packet)
        else:
            logging.warning(
            f"Unknown message type: {service_envelope.packet.decoded.portnum}"
            )
        return None

    def decrypt_packet(self, packet: mesh_pb2.MeshPacket):
        nonce_packet_id = getattr(packet, "id").to_bytes(8, "little")
        nonce_from_node = getattr(packet, "from").to_bytes(8, "little")
        nonce = nonce_packet_id + nonce_from_node
        decryptor = Cipher(
            algorithms.AES(self.config.key), modes.CTR(nonce), backend=default_backend()
        ).decryptor()
        decrypted_bytes = (
            decryptor.update(getattr(packet, "encrypted")) + decryptor.finalize()
        )

        data = mesh_pb2.Data()
        data.ParseFromString(decrypted_bytes)
        packet.decoded.CopyFrom(data)


class MyNodeInfo(MeshtasticMessage):
    def __init__(self, config: MQTTConfig):
        self.type = portnums_pb2.NODEINFO_APP
        payload = mesh_pb2.User()
        payload.id = config.userid
        payload.short_name = "MAIL"
        payload.long_name = f"Project26 Mail"
        payload.hw_model = mesh_pb2.HardwareModel.PRIVATE_HW
        payload.is_unmessagable = True
        super().__init__(payload.SerializeToString(), config)


async def main():
    global mqtt_client
    rpc = Rpc()
    rpc.start()
    deltachat = DeltaChat(rpc)
    accounts = deltachat.get_all_accounts()
    account = accounts[0]
    chat = account.get_chat_by_id(13)
    bot = Bot(account, hooks)
    async with aiomqtt.Client(
        **config.aiomqtt_config, tls_context=ssl.create_default_context()
    ) as client:
        mqtt_client = client
        t = threading.Thread(
            target=bot.run_forever,
            args=(),
        )
        t.start()
        await client.subscribe(config.receive_topic)
        message = MyNodeInfo(config)
        await client.publish(config.publish_topic, bytes(message))
        parser = MeshtasticMessageParser(config)
        async for message in client.messages:
            parsed_message = parser.parse_message(message.payload)
            envelope = mqtt_pb2.ServiceEnvelope()
            envelope.ParseFromString(message.payload)
            sender = getattr(envelope.packet, "from")
            if isinstance(parsed_message, MeshtasticTextMessage):
                print(f"Received text message: {parsed_message.text}")
                if parsed_message.text == "!ping":
                    message = MeshtasticTextMessage("pong", config)
                    await client.publish(config.publish_topic, bytes(message))
                else:
                    dmessage = chat.send_message(
                        text=parsed_message.text, override_sender_name=str(sender)
                    )
            elif isinstance(parsed_message, MeshtasticNodeInfoMessage):
                print(
                    f"Found new node {parsed_message.long_name} ({parsed_message.short_name}) with id {parsed_message.message_id}"
                )
            else:
               print("Parser returned none")


if __name__ == "__main__":
    asyncio.run(main())
