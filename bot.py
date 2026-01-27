import asyncio
import aiomqtt
from meshage.config import MQTTConfig
from meshage.messages import MeshtasticNodeInfoMessage, MeshtasticTextMessage, MeshtasticMessage
from meshage.parser import MeshtasticMessageParser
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
  if snapshot.chat.id != 13: return
  sender_snapshot = snapshot.sender.get_snapshot()
  message = MeshtasticTextMessage(f"{sender_snapshot['display_name']}: {snapshot.text}",config)
  asyncio.run(mqtt_client.publish(config.publish_topic,bytes(message)))
class NodeInfo(MeshtasticMessage):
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
  bot = Bot(account,hooks)
  async with aiomqtt.Client(**config.aiomqtt_config,tls_context=ssl.create_default_context()) as client:
    mqtt_client = client
    t = threading.Thread(target=bot.run_forever,args=(),)
    t.start()
    await client.subscribe(config.receive_topic)
    message = NodeInfo(config)
    await client.publish(config.publish_topic,bytes(message))
    parser = MeshtasticMessageParser(config)
    async for message in client.messages:
      parsed_message = parser.parse_message(message.payload)
      envelope = mqtt_pb2.ServiceEnvelope()
      envelope.ParseFromString(message.payload)
      sender = getattr(envelope.packet,"from")
      if isinstance(parsed_message,MeshtasticTextMessage):
        print(f"Received text message: {parsed_message.text}")
        if parsed_message.text == "!ping":
          message = MeshtasticTextMessage("pong",config)
          await client.publish(config.publish_topic,bytes(message))
        else:
          dmessage = chat.send_message(text=parsed_message.text,override_sender_name=str(sender))
if __name__ == "__main__":
  asyncio.run(main())
