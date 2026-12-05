"""Websocket messages exchanged between backend and frontend"""

from core.app_logging import getLogger, log_exit, Logger, redact, VERBOSE_DEBUG

LOG: Logger = getLogger(__name__)

from datetime import datetime, date
from decimal import Decimal
import pathlib
from enum import StrEnum
from json import dumps, loads
from typing import Any, Optional

from core.base_objects import BaseObject
from server.ws_token import WSToken


class MessageType(StrEnum):
    "Types of websocket messages"

    WS_TYPE_NONE = "None"
    WS_TYPE_HELLO = "Hello"
    WS_TYPE_LOGIN = "Login"
    WS_TYPE_WELCOME = "Welcome"
    WS_TYPE_BYE = "Bye"
    WS_TYPE_LOG = "Log"
    WS_TYPE_ECHO = "Echo"
    WS_TYPE_FETCH = "Fetch"
    WS_TYPE_OBJECT = "Object"
    WS_TYPE_OBJECT_SCHEMA = "ObjectSchema"
    WS_TYPE_STORE = "Store"
    WS_TYPE_FETCH_SETUP = "FetchSetup"
    WS_TYPE_OBJECT_SETUP = "ObjectSetup"
    WS_TYPE_STORE_SETUP = "StoreSetup"
    WS_TYPE_FETCH_SCHEMA = "FetchSchema"
    WS_TYPE_RESULT = "Result"


class MessageAttribute(StrEnum):
    "Key used in message paylod"

    WS_ATTR_TYPE = "type"
    WS_ATTR_TOKEN = "token"
    WS_ATTR_STATUS = "status"
    WS_ATTR_PAYLOAD = "payload"

    # Fetch
    WS_ATTR_OBJECT = "object"
    WS_ATTR_INDEX = "index"
    WS_ATTR_CONDITIONS = "conditions"

    # Hello
    WS_ATTR_SEARCH_PATH = "search_path"

    # Login
    WS_ATTR_USER = "user"
    WS_ATTR_SES_TOKEN = "ses_token"
    WS_ATTR_PREV_TOKEN = "prev_token"
    WS_ATTR_COMPONENT = "component"
    WS_ATTR_IS_PRIMARY = "is_primary"
    WS_ATTR_AUTHENTICATED_USER = "authenticated_user"

    # Welcome
    WS_ATTR_VERSION_INFO = "version_info"

    # Bye
    WS_ATTR_REASON = "reason"

    # Log
    WS_ATTR_LOGLEVEL = "log_level"
    WS_ATTR_MESSAGE = "message"
    WS_ATTR_CALLER = "caller"
    WS_ATTR_LINE_NUMBER = "line_number"


def json_encode(obj: Any) -> Any:
    "jsonize objects"
    if hasattr(obj, "json_encode"):
        return obj.json_encode()
    return str(obj) if isinstance(obj, (datetime, date, pathlib.Path, Decimal)) else obj


async def _load_value(val):
    "load content for business objects"
    if hasattr(val, "fetch") and callable(getattr(val, "fetch")):
        await val.fetch()
    return val


async def _serialize(msg_dict: dict) -> dict:
    "serialize a message dictionary replacing keys by str(key)"
    return {
        str(k): await _serialize(v) if isinstance(v, dict) else await _load_value(v)
        for k, v in msg_dict.items()
    }


def _all_subclasses(cls) -> set[type["Message"]]:
    "return subclasses recursively"
    return set(cls.__subclasses__()).union(
        [s for c in cls.__subclasses__() for s in _all_subclasses(c)]
    )


class Message(BaseObject):
    "Commons of messages"

    def __new__(cls, json_message: str | None = None, **kwa):
        LOG.debug(f"Message.__new__({cls=} {redact(json_message)=} {redact(kwa)=})")
        if json_message and isinstance(json_message, str):
            message_type = loads(json_message).get(MessageAttribute.WS_ATTR_TYPE)
            if message_type:
                for sub in _all_subclasses(cls=cls):
                    if sub.message_type() == message_type:
                        return super().__new__(sub)  # type: ignore[return-value]
        return super().__new__(cls)

    def __init__(
        self,
        json_message: str | None = None,
        msg_type: MessageType | None = MessageType.WS_TYPE_NONE,
        token: WSToken | None = None,
        status: str | None = None,
        **kwargs,
    ) -> None:
        if json_message and isinstance(json_message, str):
            self.message = loads(json_message)
            if not self.message.get(MessageAttribute.WS_ATTR_TYPE):
                self.message[MessageAttribute.WS_ATTR_TYPE] = MessageType.WS_TYPE_NONE
        else:
            if (msg_type is None) or (msg_type == MessageType.WS_TYPE_NONE):
                msg_type = self.__class__.message_type()
            self.message = {
                MessageAttribute.WS_ATTR_TYPE: msg_type,
                MessageAttribute.WS_ATTR_TOKEN: token,
            }
            if status:
                self.message |= {MessageAttribute.WS_ATTR_STATUS: status}
        self.add(kwargs)

    @classmethod
    def message_type(cls) -> MessageType:
        "type of the message"
        return MessageType.WS_TYPE_NONE

    @property
    def token(self):
        "connection token of the message"
        return self.message.get(MessageAttribute.WS_ATTR_TOKEN)

    def get_str(self, attr: MessageAttribute) -> Optional[str]:
        "get string attribute from message"
        val = self.message.get(attr, "")
        return val if isinstance(val, str) else None

    def get_int(self, attr: MessageAttribute) -> Optional[int]:
        "get integer attribute from message"
        val = self.message.get(attr, "")
        return val if isinstance(val, int) else None

    def get_dict(self, attr: MessageAttribute) -> Optional[dict]:
        "get dictionary attribute from message"
        val = self.message.get(attr, "")
        return val if isinstance(val, dict) else None

    def add(self, attrs: dict):
        "Add items to the message root that will be serialized and sent via websocket"
        self.message |= attrs

    async def serialize(self):
        "Serialize to JSON"
        LOG.debug(f"Message.serialize: message={self.message}")
        serialized_message = None
        try:
            serialized_message = await _serialize(self.message)
            return dumps(serialized_message, default=json_encode)
        except (ValueError, TypeError) as e:
            LOG.error(
                f"Error serializing message ({type(e).__name__}). "
                "Enable VERBOSE_DEBUG for redacted details."
            )
            if LOG.isEnabledFor(VERBOSE_DEBUG):
                LOG.log(VERBOSE_DEBUG, f"Message.serialize: {redact(e)=}")
                LOG.log(VERBOSE_DEBUG, f"Message.serialize: {redact(self.message)=}")
                LOG.log(
                    VERBOSE_DEBUG,
                    f"Message.serialize: {redact(serialized_message)=}",
                )
            raise

    async def handle_message(self, connection) -> "Message | None":
        "Handle unknown message type"
        _ = connection
        LOG.error(f"received unknown message ({redact(self.message)})")
        raise RuntimeError("Unknown message type")


log_exit(LOG)
