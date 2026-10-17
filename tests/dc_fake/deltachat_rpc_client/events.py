"""Re-export of the event API used as ``from deltachat_rpc_client import events``."""

from . import EventType, HookCollection, NewMessage, RawEvent

__all__ = ["EventType", "HookCollection", "NewMessage", "RawEvent"]
