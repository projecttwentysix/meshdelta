"""Shared harness for the meshdelta end-to-end tests.

Nothing here imports bot.py: the tests must be able to fail when bot.py is
wrong, so the Meshtastic wire format is implemented independently.
"""

from __future__ import annotations

import base64
import datetime
import ipaddress
import json
import os
import secrets
import socket
import subprocess
import sys
import threading
import time
from dataclasses import dataclass
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID
from meshtastic import BROADCAST_NUM
from meshtastic.protobuf import mesh_pb2, mqtt_pb2, portnums_pb2

TEXT_MESSAGE_APP = portnums_pb2.TEXT_MESSAGE_APP
NODEINFO_APP = portnums_pb2.NODEINFO_APP

TESTS_DIR = Path(__file__).resolve().parent
REPO_ROOT = TESTS_DIR.parent

CHANNEL = "longfast"
BOT_USERID = 305419896  # 0x12345678, matches [mqtt] userid in mqtt.conf
BOT_USERID_STR = "!%08x" % BOT_USERID
CHAT_ID = 13
ADMIN_EMAIL = "admin@example.com"
ROOT_TOPIC = "msh/US"

# Meshtastic default channel key; also what tests/README tells operators to use.
KEY_B64 = "1PG7OiApB1nwvP+rz05pAQ=="
KEY = base64.b64decode(KEY_B64)
KEYS = {CHANNEL: KEY}


# ---------------------------------------------------------------------------
# Meshtastic / MQTT wire format
# ---------------------------------------------------------------------------


def xor_checksum(data: bytes) -> int:
    checksum = 0
    for byte in data:
        checksum ^= byte
    return checksum


def channel_hash(channel: str, key: bytes) -> int:
    return xor_checksum(channel.encode("utf-8")) ^ xor_checksum(key)


def _cipher(key: bytes, packet_id: int, from_id: int):
    from cryptography.hazmat.backends import default_backend
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

    nonce = packet_id.to_bytes(8, "little") + from_id.to_bytes(8, "little")
    return Cipher(algorithms.AES(key), modes.CTR(nonce), backend=default_backend())


def _encrypt_data(
    key: bytes,
    packet_id: int,
    from_id: int,
    portnum: int,
    payload: bytes,
    reply_id: int = 0,
    emoji: bool = False,
) -> bytes:
    data = mesh_pb2.Data()
    data.portnum = portnum
    data.payload = payload
    data.bitfield = 1
    if reply_id:
        data.reply_id = reply_id
    if emoji:
        data.emoji = 1
    encryptor = _cipher(key, packet_id, from_id).encryptor()
    return encryptor.update(data.SerializeToString()) + encryptor.finalize()


def make_envelope(
    *,
    from_id: int,
    portnum: int,
    payload: bytes,
    key: bytes = KEY,
    channel: str = CHANNEL,
    packet_id: int | None = None,
    to: int = BROADCAST_NUM,
    reply_id: int = 0,
    emoji: bool = False,
) -> mqtt_pb2.ServiceEnvelope:
    packet_id = packet_id if packet_id is not None else secrets.randbits(32)
    packet = mesh_pb2.MeshPacket()
    packet.id = packet_id
    setattr(packet, "from", from_id)
    packet.to = to
    packet.want_ack = False
    packet.channel = channel_hash(channel, key)
    packet.hop_limit = 3
    packet.hop_start = 3
    packet.encrypted = _encrypt_data(
        key, packet_id, from_id, portnum, payload, reply_id=reply_id, emoji=emoji
    )

    envelope = mqtt_pb2.ServiceEnvelope()
    envelope.packet.CopyFrom(packet)
    envelope.channel_id = channel
    envelope.gateway_id = "!%08x" % from_id
    return envelope


def text_envelope(from_id: int, text: str, **kwargs) -> mqtt_pb2.ServiceEnvelope:
    return make_envelope(
        from_id=from_id,
        portnum=portnums_pb2.TEXT_MESSAGE_APP,
        payload=text.encode("utf-8"),
        **kwargs,
    )


def nodeinfo_envelope(from_id: int, short_name: str, long_name: str, **kwargs) -> mqtt_pb2.ServiceEnvelope:
    user = mesh_pb2.User()
    user.id = "!%08x" % from_id
    user.short_name = short_name
    user.long_name = long_name
    user.hw_model = mesh_pb2.HardwareModel.PRIVATE_HW
    return make_envelope(
        from_id=from_id,
        portnum=portnums_pb2.NODEINFO_APP,
        payload=user.SerializeToString(),
        **kwargs,
    )


def decode_envelope(raw: bytes, keys: dict[str, bytes] = KEYS) -> dict:
    """Decode a ServiceEnvelope the same way a receiving node would."""
    envelope = mqtt_pb2.ServiceEnvelope()
    envelope.ParseFromString(raw)
    packet = envelope.packet
    from_id = getattr(packet, "from")

    if packet.HasField("encrypted") and not packet.HasField("decoded"):
        decryptor = _cipher(keys[envelope.channel_id], packet.id, from_id).decryptor()
        data = mesh_pb2.Data()
        data.ParseFromString(decryptor.update(packet.encrypted) + decryptor.finalize())
        packet.decoded.CopyFrom(data)

    decoded = packet.decoded
    info = {
        "from_id": from_id,
        "from": "!%08x" % from_id,
        "to": packet.to,
        "packet_id": packet.id,
        "channel_id": envelope.channel_id,
        "gateway_id": envelope.gateway_id,
        "portnum": decoded.portnum,
        "want_response": decoded.want_response,
        "reply_id": decoded.reply_id,
        "emoji": bool(decoded.emoji),
        "text": None,
        "user": None,
    }
    if decoded.portnum == portnums_pb2.TEXT_MESSAGE_APP:
        info["text"] = decoded.payload.decode("utf-8", "replace")
    elif decoded.portnum == portnums_pb2.NODEINFO_APP:
        user = mesh_pb2.User()
        user.ParseFromString(decoded.payload)
        info["user"] = {"id": user.id, "short_name": user.short_name, "long_name": user.long_name}
    return info


# ---------------------------------------------------------------------------
# Broker (amqtt, TLS on) and probe client (paho)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CertPaths:
    ca: Path
    cert: Path
    key: Path


def generate_certs(directory: Path) -> CertPaths:
    now = datetime.datetime.now(datetime.timezone.utc)
    ca_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "meshdelta test CA")])
    ca_cert = (
        x509.CertificateBuilder()
        .subject_name(ca_name)
        .issuer_name(ca_name)
        .public_key(ca_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(days=1))
        .not_valid_after(now + datetime.timedelta(days=30))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=True,
                crl_sign=True,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        # OpenSSL 3.2+ refuses a chain whose issuer carries no SubjectKeyIdentifier:
        # verification fails with "Missing Authority Key Identifier".
        .add_extension(
            x509.SubjectKeyIdentifier.from_public_key(ca_key.public_key()), critical=False
        )
        .sign(ca_key, hashes.SHA256())
    )

    server_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    server_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")])
    server_cert = (
        x509.CertificateBuilder()
        .subject_name(server_name)
        .issuer_name(ca_name)
        .public_key(server_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(days=1))
        .not_valid_after(now + datetime.timedelta(days=30))
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(
            x509.SubjectAlternativeName(
                [x509.DNSName("localhost"), x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]
            ),
            critical=False,
        )
        .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
        .add_extension(
            x509.AuthorityKeyIdentifier.from_issuer_public_key(ca_key.public_key()),
            critical=False,
        )
        .sign(ca_key, hashes.SHA256())
    )

    paths = CertPaths(ca=directory / "ca.pem", cert=directory / "server.pem", key=directory / "server.key")
    paths.ca.write_bytes(ca_cert.public_bytes(serialization.Encoding.PEM))
    paths.cert.write_bytes(server_cert.public_bytes(serialization.Encoding.PEM))
    paths.key.write_bytes(
        server_key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.TraditionalOpenSSL,
            encryption_algorithm=serialization.NoEncryption(),
        )
    )
    return paths


class Broker:
    """Runs amqtt in a subprocess so a restart always frees the TLS port."""

    def __init__(self, certs: CertPaths, port: int = 0):
        self.certs = certs
        self.port = port or free_port()
        self._process: subprocess.Popen | None = None
        self.running = False

    def _env(self) -> dict:
        env = os.environ.copy()
        python_path = []
        if env.get("MESHDELTA_PYLIBS"):
            python_path.append(env["MESHDELTA_PYLIBS"])
        if env.get("PYTHONPATH"):
            python_path.append(env["PYTHONPATH"])
        if python_path:
            env["PYTHONPATH"] = os.pathsep.join(python_path)
        return env

    def start(self) -> None:
        self._process = subprocess.Popen(
            [
                sys.executable,
                str(TESTS_DIR / "broker_runner.py"),
                "--port",
                str(self.port),
                "--cert",
                str(self.certs.cert),
                "--key",
                str(self.certs.key),
            ],
            env=self._env(),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        deadline = time.time() + 20
        while time.time() < deadline:
            if self._process.poll() is not None:
                raise RuntimeError(f"MQTT broker exited with {self._process.returncode}")
            try:
                socket.create_connection(("127.0.0.1", self.port), timeout=0.2).close()
                self.running = True
                return
            except OSError:
                time.sleep(0.05)
        self.stop()
        raise RuntimeError("MQTT broker port never opened")

    def stop(self) -> None:
        self.running = False
        process = self._process
        self._process = None
        if process is None:
            return
        if process.poll() is None:
            process.kill()
        try:
            process.wait(10)
        except subprocess.TimeoutExpired:
            pass
        # A SIGKILLed process releases its listening socket immediately, but give
        # the kernel a moment so an immediate rebind in this process cannot race.
        deadline = time.time() + 5
        while time.time() < deadline:
            probe = socket.socket()
            try:
                probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                probe.bind(("127.0.0.1", self.port))
                return
            except OSError:
                time.sleep(0.05)
            finally:
                probe.close()

    def restart(self) -> None:
        self.stop()
        self.start()


def free_port() -> int:
    sock = socket.socket()
    try:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]
    finally:
        sock.close()


@dataclass(frozen=True)
class ProbeMessage:
    topic: str
    payload: bytes


class MqttProbe:
    """paho client subscribed to msh/#; records everything the broker sees."""

    def __init__(self, port: int, ca_path: Path):
        import paho.mqtt.client as mqtt

        self.port = port
        self._mqtt = mqtt
        self._cv = threading.Condition()
        self._messages: list[ProbeMessage] = []
        self._connected = threading.Event()
        self._client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=f"meshdelta-probe-{os.getpid()}-{secrets.token_hex(4)}",
        )
        self._client.tls_set(ca_certs=str(ca_path))
        self._client.on_connect = self._on_connect
        self._client.on_message = self._on_message
        self._client.connect("localhost", port, keepalive=15)
        self._client.loop_start()
        if not self._connected.wait(15):
            raise RuntimeError("probe could not connect to broker")
        self._subscribe()

    def _subscribe(self) -> None:
        self._client.subscribe(f"{ROOT_TOPIC}/#", qos=1)

    def _on_connect(self, client, userdata, flags, reason_code, properties=None):
        if not reason_code.is_failure:
            self._connected.set()
            client.subscribe(f"{ROOT_TOPIC}/#", qos=1)

    def _on_message(self, client, userdata, message):
        with self._cv:
            self._messages.append(ProbeMessage(message.topic, bytes(message.payload)))
            self._cv.notify_all()

    def messages(self) -> list[ProbeMessage]:
        with self._cv:
            return list(self._messages)

    def mark(self) -> int:
        with self._cv:
            return len(self._messages)

    def since(self, mark: int) -> list[ProbeMessage]:
        with self._cv:
            return list(self._messages[mark:])

    def wait_for(self, predicate, timeout: float = 20.0, description: str = "", since: int = 0):
        deadline = time.time() + timeout
        with self._cv:
            while True:
                for message in self._messages[since:]:
                    if predicate(message):
                        return message
                remaining = deadline - time.time()
                if remaining <= 0:
                    topics = [m.topic for m in self._messages[-10:]]
                    raise AssertionError(
                        f"timed out waiting for {description or predicate}; last topics: {topics}"
                    )
                self._cv.wait(remaining)

    def expect_none(self, predicate, timeout: float = 1.5, since: int = 0) -> None:
        deadline = time.time() + timeout
        with self._cv:
            while True:
                for message in self._messages[since:]:
                    if predicate(message):
                        raise AssertionError(f"unexpected MQTT message on {message.topic}")
                remaining = deadline - time.time()
                if remaining <= 0:
                    return
                self._cv.wait(remaining)

    def publish(self, topic: str, payload: bytes, qos: int = 1) -> None:
        info = self._client.publish(topic, payload, qos=qos)
        if info.rc != self._mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(f"probe publish failed: {info.rc}")
        info.wait_for_publish(10)

    def reconnect(self) -> None:
        self._connected.clear()
        deadline = time.time() + 20
        while True:
            try:
                self._client.reconnect()
                break
            except OSError:
                if time.time() > deadline:
                    raise
                time.sleep(0.25)
        if not self._connected.wait(15):
            raise RuntimeError("probe could not reconnect to broker")
        self._subscribe()

    def close(self) -> None:
        try:
            self._client.disconnect()
        finally:
            self._client.loop_stop()


# ---------------------------------------------------------------------------
# Fake Delta Chat control channel (test side)
# ---------------------------------------------------------------------------


class DcControl:
    """Accepts the fake deltachat_rpc_client connection and exchanges JSON events."""

    def __init__(self) -> None:
        self._server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server.bind(("127.0.0.1", 0))
        self.port = self._server.getsockname()[1]
        self._server.listen(1)
        self._conn: socket.socket | None = None
        self._lock = threading.Lock()
        self._cv = threading.Condition()
        self._events: list[dict] = []
        self._thread = threading.Thread(target=self._accept_loop, name="dc-control", daemon=True)
        self._thread.start()

    def _accept_loop(self) -> None:
        """Serve bot connections one after another: a test may restart the bot."""
        while True:
            try:
                conn, _ = self._server.accept()
            except OSError:
                return
            with self._lock:
                self._conn = conn
            threading.Thread(target=self._read_loop, args=(conn,), name="dc-reader", daemon=True).start()

    def _read_loop(self, conn: socket.socket) -> None:
        try:
            reader = conn.makefile("r", encoding="utf-8")
            for line in reader:
                line = line.strip()
                if not line:
                    continue
                event = json.loads(line)
                with self._cv:
                    self._events.append(event)
                    self._cv.notify_all()
        except (OSError, ValueError):
            return
        finally:
            with self._lock:
                if self._conn is conn:
                    self._conn = None

    def send(self, **command) -> None:
        data = (json.dumps(command) + "\n").encode("utf-8")
        with self._lock:
            if self._conn is None:
                raise RuntimeError("fake Delta Chat client is not connected")
            self._conn.sendall(data)

    def incoming(
        self,
        text: str,
        *,
        chat_id: int = CHAT_ID,
        addr: str = "alice@example.com",
        name: str = "Alice",
        message_id: int | None = None,
        reply_to: int | None = None,
    ) -> None:
        command = dict(type="incoming", chat_id=chat_id, text=text, addr=addr, display_name=name)
        if message_id is not None:
            command["id"] = message_id
        if reply_to is not None:
            command["reply_to"] = reply_to
        self.send(**command)

    def reaction(self, msg_id: int, reaction: str) -> None:
        """Fire a Delta Chat reaction event for a message the bot can see."""
        self.send(type="reaction", msg_id=msg_id, reaction=reaction)

    def events(self, kind: str | None = None) -> list[dict]:
        with self._cv:
            items = list(self._events)
        return [e for e in items if kind is None or e.get("type") == kind]

    def mark(self) -> int:
        with self._cv:
            return len(self._events)

    def since(self, mark: int) -> list[dict]:
        with self._cv:
            return list(self._events[mark:])

    def wait_for(self, predicate, timeout: float = 20.0, description: str = "", since: int = 0):
        deadline = time.time() + timeout
        with self._cv:
            while True:
                for event in self._events[since:]:
                    if predicate(event):
                        return event
                remaining = deadline - time.time()
                if remaining <= 0:
                    raise AssertionError(
                        f"timed out waiting for {description or predicate}; events: {self._events[-10:]}"
                    )
                self._cv.wait(remaining)

    def expect_none(self, predicate, timeout: float = 1.5, since: int = 0) -> None:
        deadline = time.time() + timeout
        with self._cv:
            while True:
                for event in self._events[since:]:
                    if predicate(event):
                        raise AssertionError(f"unexpected Delta Chat event: {event}")
                remaining = deadline - time.time()
                if remaining <= 0:
                    return
                self._cv.wait(remaining)

    def wait_connected(self, timeout: float = 20.0) -> None:
        self.wait_for(lambda e: e.get("type") == "ready", timeout=timeout, description="fake DC ready")

    def close(self) -> None:
        try:
            self._server.close()
        finally:
            if self._conn is not None:
                try:
                    self._conn.close()
                except OSError:
                    pass


# ---------------------------------------------------------------------------
# bot.py subprocess
# ---------------------------------------------------------------------------


class BotProcess:
    def __init__(self, process: subprocess.Popen, workdir: Path, log_path: Path):
        self.process = process
        self.workdir = workdir
        self.log_path = log_path
        self._log_handle = None

    def read_log(self) -> str:
        try:
            return self.log_path.read_text(encoding="utf-8", errors="replace")
        except FileNotFoundError:
            return ""

    def stop(self) -> None:
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(10)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(5)
        if self._log_handle is not None:
            self._log_handle.close()
            self._log_handle = None


def bot_config(
    port: int,
    *,
    admin_email: str = ADMIN_EMAIL,
    chats: dict[str, int] | None = None,
    outbound_mode: str | None = None,
) -> str:
    chats = chats or {CHANNEL: CHAT_ID}
    chat_lines = "\n".join(f"{channel} = {chat_id}" for channel, chat_id in chats.items())
    outbound_line = f"outbound_mode = {outbound_mode}\n" if outbound_mode else ""
    return f"""[mqtt]
host = localhost
port = {port}
username = test
password = test
root_topic = {ROOT_TOPIC}
userid = {BOT_USERID}
admin_email = {admin_email}
message_delay_seconds = 0
{outbound_line}
[keys]
{CHANNEL} = 1PG7OiApB1nwvP+rz05pAQ==

[chats]
{chat_lines}
"""


def bot_config_multi(brokers: list[dict], *, admin_email: str = ADMIN_EMAIL) -> str:
    """Config with several `[broker:<name>]` sections.

    Each broker dict: name, port, channel, chat_id, and optionally root_topic,
    userid, key (base64 text), label.
    """
    lines = [
        "[general]",
        f"admin_email = {admin_email}",
        "brokers = " + ", ".join(broker["name"] for broker in brokers),
        "",
    ]
    for broker in brokers:
        lines += [
            f"[broker:{broker['name']}]",
            "host = localhost",
            f"port = {broker['port']}",
            "username = test",
            "password = test",
            f"root_topic = {broker.get('root_topic', ROOT_TOPIC)}",
            f"userid = {broker.get('userid', BOT_USERID)}",
            "message_delay_seconds = 0",
        ]
        if broker.get("label"):
            lines.append(f"label = {broker['label']}")
        lines += [
            "",
            f"[keys:{broker['name']}]",
            f"{broker['channel']} = {broker.get('key', KEY_B64)}",
            "",
            f"[chats:{broker['name']}]",
            f"{broker['channel']} = {broker['chat_id']}",
            "",
        ]
    return "\n".join(lines)


def spawn_bot(
    *,
    port: int,
    workdir: Path,
    dc_port: int,
    ca_path: Path,
    admin_email: str = ADMIN_EMAIL,
    nodes: dict[str, str] | None = None,
    chats: dict[str, int] | None = None,
    label: str = "bot",
    brokers: list[dict] | None = None,
    outbound_mode: str | None = None,
) -> BotProcess:
    workdir.mkdir(parents=True, exist_ok=True)
    if brokers is None:
        config_text = bot_config(
            port, admin_email=admin_email, chats=chats, outbound_mode=outbound_mode
        )
    else:
        config_text = bot_config_multi(brokers, admin_email=admin_email)
    (workdir / "mqtt.conf").write_text(config_text, encoding="utf-8")
    if nodes is not None:
        (workdir / "nodes.json").write_text(json.dumps(nodes), encoding="utf-8")

    env = os.environ.copy()
    python_path = [str(TESTS_DIR / "dc_fake")]
    if env.get("MESHDELTA_PYLIBS"):
        python_path.append(env["MESHDELTA_PYLIBS"])
    if env.get("PYTHONPATH"):
        python_path.append(env["PYTHONPATH"])
    env["PYTHONPATH"] = os.pathsep.join(python_path)
    env["SSL_CERT_FILE"] = str(ca_path)
    env["DCTEST_CONTROL"] = f"127.0.0.1:{dc_port}"
    env["PYTHONUNBUFFERED"] = "1"

    log_path = workdir / f"{label}.log"
    handle = open(log_path, "w", encoding="utf-8")
    process = subprocess.Popen(
        [sys.executable, str(REPO_ROOT / "bot.py")],
        cwd=str(workdir),
        env=env,
        stdout=handle,
        stderr=subprocess.STDOUT,
    )
    bot = BotProcess(process, workdir, log_path)
    bot._log_handle = handle
    return bot


def is_bot_announcement(message: ProbeMessage) -> bool:
    if f"/2/e/{CHANNEL}/{BOT_USERID_STR}" not in message.topic:
        return False
    try:
        info = decode_envelope(message.payload)
    except Exception:
        return False
    return info["from_id"] == BOT_USERID and info["user"] is not None


def wait_ready(probe: MqttProbe, bot: BotProcess, timeout: float = 25.0) -> ProbeMessage:
    try:
        return probe.wait_for(is_bot_announcement, timeout=timeout, description="bot startup NODEINFO announcement")
    except AssertionError as error:
        raise AssertionError(f"{error}\n--- bot output ---\n{bot.read_log()}") from None


def is_outgoing_text(expected: str):
    def predicate(message: ProbeMessage) -> bool:
        if not message.topic.endswith(f"/2/e/{CHANNEL}/{BOT_USERID_STR}"):
            return False
        try:
            info = decode_envelope(message.payload)
        except Exception:
            return False
        return info["from_id"] == BOT_USERID and info["text"] == expected

    return predicate

def wait_logged(bot: BotProcess, fragment: str, timeout: float = 25.0) -> str:
    """Wait until the bot's own output contains `fragment` (listen-only has no announcement)."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        log = bot.read_log()
        if fragment in log:
            return log
        time.sleep(0.2)
    raise AssertionError(f"timed out waiting for {fragment!r}\n--- bot output ---\n{bot.read_log()}")


def run_check(workdir: Path, *, config_text: str | None = None) -> tuple[int, str]:
    """Run `bot.py --check` in a directory and return (exit code, output)."""
    workdir.mkdir(parents=True, exist_ok=True)
    if config_text is not None:
        (workdir / "mqtt.conf").write_text(config_text, encoding="utf-8")
    env = os.environ.copy()
    python_path = [str(TESTS_DIR / "dc_fake")]
    if env.get("MESHDELTA_PYLIBS"):
        python_path.append(env["MESHDELTA_PYLIBS"])
    if env.get("PYTHONPATH"):
        python_path.append(env["PYTHONPATH"])
    env["PYTHONPATH"] = os.pathsep.join(python_path)
    completed = subprocess.run(
        [sys.executable, str(REPO_ROOT / "bot.py"), "--check"],
        cwd=str(workdir),
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    return completed.returncode, completed.stdout + completed.stderr
