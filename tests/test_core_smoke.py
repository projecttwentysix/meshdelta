"""Smoke test against the *real* Delta Chat core.

The rest of this suite replaces ``deltachat_rpc_client`` with ``tests/dc_fake``
for the bot subprocess, which is exactly what we want when testing the bridge
logic: no mail server, no network, fast.  But it also means the e2e suite says
nothing about whether the bot is compatible with the core it ships with -- and
the client dispatches unknown methods through ``Rpc.__getattr__``, so a core
that dropped a method does not fail on import: it fails at call time, where
bot.py turns the error into a friendly "Failed: ..." message.

This module is the missing half.  It starts the real ``deltachat-rpc-server``
from ``PATH`` (installed from PyPI, usually into the same venv as the client)
and asserts that the API surface bot.py depends on is still there and still
answers.

Skipped, not failed, when the core is not installed, so a checkout without it
still gets the regular e2e suite.

Maintenance contract: when bot.py starts calling a new RPC method, add it to
``RAW_RPC_CALLS`` (if calling it is harmless) or to ``WRAPPED_METHODS``.
"""

from __future__ import annotations

import importlib.metadata
import inspect
import os
import re
import shutil
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.core

CLIENT_PACKAGE = "deltachat-rpc-client"
SERVER_BINARY = "deltachat-rpc-server"

# Account wrappers bot.py uses.  ``@futuremethod`` hides the real signature
# behind ``__get__``, so presence is all that can be checked here.
WRAPPED_METHODS = [
    "get_config",
    "set_config",
    "get_chat_by_id",
    "get_message_by_id",
    "list_transports",
    "add_transport_from_qr",
    "add_or_update_transport",
    "delete_transport",
]

# Raw ``rpc.<name>(account.id, *args)`` calls bot.py makes, with arguments
# that are safe offline.  Each one must be *known* to the core: an unconfigured
# account may refuse, but "Method not found" means the API was renamed.
RAW_RPC_CALLS = {
    "list_transports": (),
    "get_message": (1,),
    "resend_messages": ([],),
    "delete_transport": ("smoke@example.invalid",),
}

# What a JSON-RPC server answers for an unknown method (-32601).
_UNKNOWN_METHOD = re.compile(r"method\s+not\s+found|unknown\s+method", re.IGNORECASE)


def _rpc_server_path():
    """Locate the core: explicit override, then PATH, then next to this python.

    ``.venv/bin/python -m pytest`` does not put ``.venv/bin`` on PATH, and the
    binary installed by ``deltachat-rpc-server`` lives exactly there, so PATH
    alone is not enough.
    """
    explicit = os.environ.get("DC_RPC_SERVER")
    if explicit:
        return explicit
    found = shutil.which(SERVER_BINARY)
    if found:
        return found
    sibling = Path(sys.executable).parent / SERVER_BINARY
    if sibling.exists():
        return str(sibling)
    return None


def _client():
    """Import the real client, skipping or failing if it is not the real one."""
    try:
        import deltachat_rpc_client as dc_client
    except ImportError:  # pragma: no cover - depends on how the suite is run
        pytest.skip(f"{CLIENT_PACKAGE} is not installed")

    module_path = Path(dc_client.__file__).resolve()
    if "dc_fake" in module_path.parts:
        # Not a skip: the smoke would silently test the stub and always pass.
        pytest.fail(
            "deltachat_rpc_client resolved to tests/dc_fake "
            f"({module_path}); run this module without the fake on sys.path"
        )
    return dc_client


@pytest.fixture(scope="module")
def core(tmp_path_factory):
    dc_client = _client()

    server = _rpc_server_path()
    if server is None:
        pytest.skip(
            f"{SERVER_BINARY} not found (PATH or next to {sys.executable}); "
            f"install it pinned to the client version: "
            f"pip install {CLIENT_PACKAGE}==X {SERVER_BINARY}==X"
        )

    accounts_dir = tmp_path_factory.mktemp("dc-accounts")
    rpc = dc_client.Rpc(accounts_dir=str(accounts_dir), rpc_server_path=server)
    rpc.start()  # blocks until the core answers get_system_info()
    try:
        deltachat = dc_client.DeltaChat(rpc)
        account = deltachat.add_account()
        yield dc_client, deltachat, rpc, account
    finally:
        rpc.close()


def test_core_version_matches_client(core):
    """Client and core are released together; a mismatch is the usual breakage."""
    _dc_client, deltachat, _rpc, _account = core

    core_version = deltachat.get_system_info()["deltachat_core_version"]
    client_version = importlib.metadata.version(CLIENT_PACKAGE)

    assert _normalise(core_version) == _normalise(client_version), (
        f"core {core_version!r} does not match client {client_version!r}; "
        "pin both to the same version"
    )


def test_account_roundtrip(core):
    """The transport works in both directions, not just the health check."""
    _dc_client, _deltachat, _rpc, account = core

    # `configured_addr` is what bot.py reads to decide whether a transport is
    # configured; it is unset on a fresh account.
    assert not account.get_config("configured_addr")

    account.set_config("displayname", "meshdelta smoke")
    assert account.get_config("displayname") == "meshdelta smoke"


def test_wrapped_api_surface(core):
    _dc_client, _deltachat, _rpc, account = core

    missing = [name for name in WRAPPED_METHODS if not callable(getattr(account, name, None))]
    assert not missing, f"client no longer exposes: {', '.join(missing)}"


@pytest.mark.parametrize("method,args", sorted(RAW_RPC_CALLS.items()))
def test_raw_rpc_method_is_known_to_the_core(core, method, args):
    _dc_client, _deltachat, rpc, account = core

    from deltachat_rpc_client.rpc import JsonRpcError

    try:
        getattr(rpc, method)(account.id, *args)
    except JsonRpcError as error:
        # A refusal is fine; an unknown method is not: it means the core
        # renamed or dropped the call and bot.py would surface it as
        # "Failed: {'code': -32601, ...}".
        assert not _UNKNOWN_METHOD.search(str(error)), (
            f"core does not know rpc.{method}(); bot.py calls it"
        )


def test_chat_send_message_accepts_override_sender_name(core):
    """bot.py passes this keyword when relaying mesh traffic into a chat."""
    dc_client, _deltachat, _rpc, _account = core

    parameters = inspect.signature(dc_client.Chat.send_message).parameters
    assert "override_sender_name" in parameters, (
        "Chat.send_message lost override_sender_name; relayed messages would "
        "lose their meshtastic sender name"
    )


def _normalise(version: str) -> str:
    """`v2.63.0`, `2.63.0` and `2.63.0-1-gabcdef` all compare as `2.63.0`."""
    match = re.search(r"(\d+)\.(\d+)\.(\d+)", str(version))
    return ".".join(match.groups()) if match else str(version)
