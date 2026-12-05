"""Handle a websocket connection"""

import websockets
import websockets.exceptions
import json

from core.app_logging import (
    get_context_logger,
    getLogger,
    Logger,
    log_exit,
    DEBUG,
    VERBOSE_DEBUG,
    pprint_lines,
    redact_truncate,
)

LOG: Logger = getLogger(__name__)

import core.exceptions
from core.app import App
from core.exceptions import WSConnectionError
from messages.message import Message, MessageAttribute
from messages.login import HelloMessage, ByeMessage, LoginMessage
from messages.admin import LogMessage, EchoMessage
from messages.setup import FetchSetupMessage, StoreSetupMessage
from messages.result_message import RESULT_CODE, ResultMessage
from server.ws_connection_base import WSConnectionBase
from server.ws_message_sender import WSMessageSender
from server.ws_token import WSToken
from server.session import Session
from bom_persistent.management.user import GenericUser


class WSConnection(WSConnectionBase):
    """Websocket connection created by the client"""

    connections: dict[str, "WSConnection"] = {}

    def __init__(self, websocket, sock_nbr) -> None:
        self._socket = websocket
        self._socket_nbr = sock_nbr
        self._session: Session | None = None
        self._conn_nbr = sock_nbr
        self._comp = None
        self.is_primary = False
        self._token = WSToken(inactive_seconds_timeout=None)
        self._authenticated_user: str | None = None
        self._authorized_user: GenericUser | None = None
        self.subscribers: list[WSMessageSender] = []
        self.conn_logger = get_context_logger(LOG, **self.connection_context)
        self._register_connection()

    def __str__(self) -> str:
        return f"WSConnection({self._comp})"

    def _register_connection(self, key: str | None = None) -> None:
        if key:
            self._comp = key
        # remove existing entry
        self._unregister_connection()
        # self.conn_logger.debug(f"WS_Connection._register_connection({key=}): adding '{key or self._socket_nbr}'")
        WSConnection.connections |= {(key or self._socket_nbr): self}
        # self.conn_logger.debug(f"{WSConnection.connections=}")

    def register_message_sender(self, sender: WSMessageSender):
        "register a message sender to this connection"
        self.subscribers.append(sender)
        # self.conn_logger.debug(f"Registered {sender} as message sender")

    def _unregister_connection(self):
        for key in [k for k, v in WSConnection.connections.items() if v is self]:
            # self.conn_logger.debug(
            #     f"WS_Connection._unregister_connection(): del connection {key}"
            # )
            del WSConnection.connections[key]

    def unregister_message_sender(self, sender: WSMessageSender):
        "unregister a message sender from this connection"
        try:
            self.subscribers.remove(sender)
            # self.conn_logger.debug(f"Unregistered {sender} as message sender")
        except ValueError:
            self.conn_logger.warning(f"Sender {sender} not found in subscribers list")

    def unregister_other_senders(self, sender_to_keep: WSMessageSender):
        """Unregister all message senders except the specified one from this connection."""
        for sender in list(self.subscribers):
            if sender is not sender_to_keep:
                sender.release_subscriptions()

    @property
    def connection_context(self):
        "identifying string (for logging)"
        descr = {"socket": self._socket_nbr}
        if self._session:
            descr["session"] = self._session.session_id
        if self._comp:
            descr["comp"] = self._comp
        return descr

    @property
    def authenticated_user(self) -> str | None:
        "username authenticated out-of-band (e.g. via auth proxy header)"
        return self._authenticated_user

    @property
    def session(self):
        "session this connection is contained in"
        return self._session

    @session.setter
    def session(self, ses):
        self._session = ses
        self._conn_nbr = ses.add_connection(self)
        self.conn_logger = get_context_logger(LOG, **self.connection_context)

    async def _send(self, payload):
        try:
            await self._socket.send(payload)
        except websockets.exceptions.ConnectionClosed as exc:
            # Client vanished (e.g. tab closed) before we noticed on the read side.
            self.conn_logger.debug(
                f"WSConnection._send(): send failed, connection closed: {exc}"
            )
            raise core.exceptions.WSConnectionClosed(
                f"Connection closed while sending ({exc})"
            ) from exc
        if self.conn_logger.isEnabledFor(VERBOSE_DEBUG):
            self.conn_logger.debug("WSConnection._send(): sent message:")
            try:
                payloaded = json.loads(payload)
            except Exception:
                payloaded = payload
            for line in pprint_lines(payloaded):
                LOG.log(VERBOSE_DEBUG, f"  {line}")
        elif self.conn_logger.isEnabledFor(DEBUG):
            self.conn_logger.debug(
                f"WSConnection._send(): sent message: {redact_truncate(payload,max_length=90)}"
            )

    async def send_message(self, message: Message, status=False):
        "Send a message to the client using current connection"
        # LOG.debug(f"WS_Connection.send_message({message.__class__.__name__}, {status=})")
        if status:
            message.add({MessageAttribute.WS_ATTR_STATUS: App.status})
        if not message.get_str(MessageAttribute.WS_ATTR_TOKEN):
            message.add({MessageAttribute.WS_ATTR_TOKEN: self._token})
        await self._send(await message.serialize())

    async def send_message_to_component(self, comp, msg):
        """
        Send a message to component(s) on a specified connection or
        list of connections (if 'comp=="*" send to all component connections).
        """
        self.conn_logger.debug(redact_truncate(f"Send {msg} to {comp}"))
        if comp == "*":
            conns = WSConnection.connections.values()
        else:
            conns = [WSConnection.connections.get(comp, self)]
        for conn in conns:
            await conn._send(msg)  # pylint: disable=protected-access

    @property
    def client_token(self) -> WSToken | None:
        "get client token associated with this connection"
        return getattr(self, "_client_token", None)

    def set_connection_user(self, user: GenericUser) -> None:
        "set the authorized user for this connection"
        self._authorized_user = user

    async def start_connection(
        self,
        authenticated_user: str | None = None,
        # clienttoken: WSToken | None = None,
        # client_token_valid: bool = False,
    ) -> Session | None:
        "say hello and expect Login"
        self.conn_logger.debug(
            f"start_connection({authenticated_user=})"
            # f", {redact({'clienttoken': clienttoken})}"
            # f", {client_token_valid=}), say hello"
        )
        self._authenticated_user = authenticated_user
        # self._client_token = clienttoken
        await self.send_message(
            HelloMessage(
                token=self._token,
                status=App.status,
                authenticated_user=(True if (authenticated_user) else None),
            )
        )
        try:
            while json_message := await self._socket.recv():
                if self.conn_logger.isEnabledFor(VERBOSE_DEBUG):
                    # self.conn_logger.debug(f"sent message: {payload}")
                    try:
                        debug_message = json.loads(json_message)
                    except Exception as exc:
                        self.conn_logger.error(
                            f"WS_Connection.start_connection(): failed to parse reply to hello ({exc})"
                        )
                        debug_message = json_message
                    self.conn_logger.log(
                        VERBOSE_DEBUG,
                        "WS_Connection.start_connection(): reply to hello is:",
                    )
                    for line in pprint_lines(debug_message):
                        LOG.log(VERBOSE_DEBUG, f"    {line}")
                elif self.conn_logger.isEnabledFor(DEBUG):
                    self.conn_logger.debug(
                        f"WS_Connection.start_connection(): reply to hello is: {redact_truncate(json_message, max_length=80)}"
                    )
                msg = Message(json_message=json_message)
                if isinstance(msg, LoginMessage):
                    self._register_connection(
                        msg.message.get(MessageAttribute.WS_ATTR_COMPONENT)
                    )
                    self.is_primary = msg.message.get(
                        MessageAttribute.WS_ATTR_IS_PRIMARY, False
                    )
                    await self.handle_message(msg, check_ses_token=False)
                    break
                if isinstance(
                    msg, (LogMessage, FetchSetupMessage, StoreSetupMessage, EchoMessage)
                ):
                    await self.handle_message(msg, check_ses_token=False)
                    continue
                self.conn_logger.error(
                    f"WS_Connection.start_connection(): unhandled {msg.__class__.__name__}"
                )
                await self.abort_connection("Login expected")
        except websockets.exceptions.ConnectionClosed as exc:
            self.conn_logger.debug(f"Connection closed by socket: {exc}")
            return None
        except core.exceptions.WSConnectionClosed as exc:
            self.conn_logger.debug(f"Connection closed by handler: {exc}")
            return None
        except Exception as exc:
            self.conn_logger.error(f"Start connection failed in handler ({exc})")
            raise WSConnectionError("Connection start failed") from exc
        else:
            self.conn_logger.log(
                VERBOSE_DEBUG,
                "start connection handshake completed"
                f'(user={self._authorized_user.display_name if self._authorized_user else "<no user>"})',
            )
            return self._session

    async def abort_connection(
        self, reason: str | None = None, token: WSToken | None = None
    ):
        "say goodbye"
        await self.send_message(ByeMessage(token=token, reason=reason))
        raise core.exceptions.WSConnectionClosed(f"Connection aborted ({reason})")

    def connection_closed(self):
        "call when connection has been closed"
        # LOG.debug(f"WS_Connection.connection_closed({self._socket_nbr=})")
        # LOG.debug(f"Current subscribers: {self.subscribers=}")
        for sender in self.subscribers:
            sender.handle_connection_closed()
        self._unregister_connection()
        self._token.invalidate()

    async def handle_message(self, message: Message, check_ses_token=True):
        """Validate, dispatch and respond to an incoming client message."""
        if isinstance(message, LogMessage):
            # LogMessage is handled without checking the session token, as it may be sent before login.
            await message.handle_message(self)
            return
        if self._token != message.token:
            self.conn_logger.warning(f"Received invalid token.")
            await self.abort_connection(reason="Invalid Token", token=message.token)
            raise RuntimeError("Abort connection failed")
        if check_ses_token:
            # Check if the session token is valid for this connection
            if not self._session:
                self.conn_logger.error("No session associated with this connection")
                await self.abort_connection(
                    reason="No session associated with this connection"
                )
                return
            if not WSToken.check_token(str(self._session.token)):
                self.conn_logger.warning("Received invalid session token.")
                await self.abort_connection(
                    reason="Invalid session token", token=message.token
                )
                return
        # self.conn_logger.debug(f"Received message")

        try:
            response = await message.handle_message(self)

        except core.exceptions.WSConnectionClosed:
            raise
        except Exception:
            self.conn_logger.exception("Error handling message.")

            response = ResultMessage(
                token=message.token,
                message="Error handling message.",
                result_code=RESULT_CODE.FAILURE,
            )

            try:
                await self.send_message(response)
            except core.exceptions.WSConnectionClosed:
                raise
            except Exception:
                self.conn_logger.exception("Error sending failure response.")
            await self.abort_connection(
                reason="Error handling message", token=message.token
            )
            return

        if response is None:
            self.conn_logger.debug("No response generated for message.")

            response = ResultMessage(
                token=message.token,
                message="Operation successfully handled.",
                result_code=RESULT_CODE.SUCCESS,
            )
        try:
            await self.send_message(response)
        except core.exceptions.WSConnectionClosed:
            raise
        except Exception:
            self.conn_logger.exception("Error sending response.")
            await self.abort_connection(
                reason="Error sending response", token=message.token
            )
            return


log_exit(LOG)
