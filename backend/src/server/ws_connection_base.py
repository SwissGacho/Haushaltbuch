"""Base class for WebSocket connections"""


class SessionBase:
    "a user session with limited lifetime"

    @property
    def user(self):
        "get user associated with session"
        raise NotImplementedError()


class WSConnectionBase:
    "Base class for WebSocket connections"

    is_primary: bool

    def _register_connection(self, key: str | None = None) -> None:
        raise NotImplementedError()

    def register_message_sender(self, sender):
        """register a sender that will send messages through this connection"""
        raise NotImplementedError()

    def _unregister_connection(self):
        """unregister this connection"""
        raise NotImplementedError()

    def unregister_message_sender(self, sender):
        """notify the connection that sender will no longer use this connection"""
        raise NotImplementedError()

    def unregister_other_senders(self, sender_to_keep):
        """unregister all senders except the provided sender from this connection"""
        raise NotImplementedError()

    @property
    def connection_context(self):
        """get connection identifier"""
        raise NotImplementedError()

    @property
    def authenticated_user(self) -> str | None:
        "username authenticated out-of-band (e.g. via auth proxy header)"
        raise NotImplementedError()

    @property
    def session(self):
        """get/set session associated with connection"""
        raise NotImplementedError()

    @session.setter
    def session(self, ses):
        raise NotImplementedError()

    async def _send(self, payload):
        raise NotImplementedError()

    async def send_message(self, message, status=False):
        """send a message to the client"""
        raise NotImplementedError()

    async def send_message_to_component(self, comp, msg):
        """send a message to a specific component"""
        raise NotImplementedError()

    def set_connection_user(self, user) -> None:
        "set the authorized user for this connection"
        raise NotImplementedError()

    async def start_connection(self):
        """say hello and expect Login"""
        raise NotImplementedError()

    async def abort_connection(self, reason: str | None = None, token=None):
        """say goodbye"""
        raise NotImplementedError()

    def connection_closed(self):
        """call when connection has been closed"""
        raise NotImplementedError()

    async def handle_message(self, message):
        """accept a message from the client and trigger according actions"""
        raise NotImplementedError()
