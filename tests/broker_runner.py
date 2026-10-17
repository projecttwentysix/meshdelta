"""Standalone MQTT broker process used by the E2E harness.

Run as a subprocess so that a hard restart (SIGKILL) always releases the port,
which in-process amqtt does not do reliably while TLS connections are open.

    python broker_runner.py --cert server.pem --key server.key --port 8883
"""

from __future__ import annotations

import argparse
import asyncio

from amqtt.broker import Broker


def build_config(port: int, certfile: str, keyfile: str) -> dict:
    return {
        "listeners": {
            "default": {
                "type": "tcp",
                "bind": f"127.0.0.1:{port}",
                "ssl": True,
                "certfile": certfile,
                "keyfile": keyfile,
            }
        },
        "plugins": ["amqtt.plugins.authentication.AnonymousAuthPlugin", "amqtt.plugins.sys.broker.BrokerSysPlugin"],
        "auth": {"allow-anonymous": True},
        "topic-check": {"enabled": False},
    }


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--cert", required=True)
    parser.add_argument("--key", required=True)
    args = parser.parse_args()

    broker = Broker(build_config(args.port, args.cert, args.key))
    await broker.start()
    await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
