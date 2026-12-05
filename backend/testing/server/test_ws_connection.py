"""Test suite for websocket connections"""

import unittest
from unittest.mock import Mock, AsyncMock, patch
import inspect

import websockets.exceptions
import core.exceptions
from server.ws_connection import WSConnection
from messages.message import MessageType, MessageAttribute
from messages.login import HelloMessage, ByeMessage, LoginMessage

from ...src.messages.result_message import RESULT_CODE


class Test_100_WS_Connection(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.connection = WSConnection(
            websocket=AsyncMock(name="mockSocket"), sock_nbr=99
        )
        # Avoid expected error logs cluttering test output when exercising
        # negative handshake scenarios.
        self.connection.conn_logger = Mock(name="WSConnection.LOG")
        self.connection.conn_logger.isEnabledFor.return_value = False
        self.connection._token = "mockToken"
        self.MockApp = Mock(return_value="MockStatus")
        return super().setUp()

    async def test_101__send(self):
        self.connection._socket.send = AsyncMock(name="websocket.send")
        mock_payload = Mock()
        await self.connection._send(mock_payload)
        self.connection._socket.send.assert_awaited_once_with(mock_payload)

    async def test_101a__send_connection_closed_is_translated(self):
        closed_exc = websockets.exceptions.ConnectionClosedOK(None, None)
        self.connection._socket.send = AsyncMock(
            name="websocket.send", side_effect=closed_exc
        )
        mock_payload = Mock()
        with self.assertRaises(core.exceptions.WSConnectionClosed) as ctx:
            await self.connection._send(mock_payload)
        self.assertIs(ctx.exception.__cause__, closed_exc)

    async def _102_send_message(self, status=None):
        self.connection._send = AsyncMock(name="_send")
        mock_message = Mock(name="message")
        mock_message.add = Mock()
        mock_serialized = "mockSerializedMessage"
        mock_message.serialize = AsyncMock(return_value=mock_serialized)
        if status is None:
            arg = {}
        else:
            arg = {"status": status}

        with (patch("server.ws_connection.App", self.MockApp),):
            await self.connection.send_message(mock_message, **arg)

        if status:
            mock_message.add.assert_called_once_with(
                {MessageAttribute.WS_ATTR_STATUS: self.MockApp.status}
            )
        else:
            mock_message.add.assert_not_called()
        self.connection._send.assert_awaited_once_with(mock_serialized)

    async def test_102a_send_message_without_status(self):
        await self._102_send_message()

    async def test_102b_send_message_with_status(self):
        await self._102_send_message(status=True)

    async def test_102c_send_message_with_status_false(self):
        await self._102_send_message(status=False)

    async def _103_start_connection(
        self,
        login_arg="",
        authenticated_user="mock-authenticated-user",
        expected_authenticated_user=None,
    ):
        mock_hello_message = Mock(name="mock_hello_message")
        MockHelloMessage = Mock(name="HelloMessage", return_value=mock_hello_message)
        mock_message = Mock(name="mock_message")
        mock_login_message = Mock(LoginMessage())
        if inspect.isclass(login_arg):
            if login_arg is core.exceptions.WSConnectionClosed:
                exp_result = "ConnCloseExc"
            else:
                exp_result = "AnyExc"
            MockMessage = Mock(name="LoginMessage", return_value=mock_login_message)
        elif login_arg == "mockJSONlogin":
            exp_result = "success"
            MockMessage = Mock(name="LoginMessage", return_value=mock_login_message)
        else:
            exp_result = "AbortLogin"
            mock_message.message_type = Mock(return_value="other")
            MockMessage = Mock(name="OtherMessage", return_value=mock_message)

        self.connection._socket = Mock()
        self.connection._socket.recv = AsyncMock(
            name="websocket.recv", return_value=mock_message
        )
        self.connection.send_message = AsyncMock(name="send_message")
        self.connection.abort_connection = AsyncMock(
            name="abort_connection", side_effect=core.exceptions.WSConnectionClosed
        )
        self.connection.handle_message = AsyncMock(
            name="handle_message",
            side_effect=(
                login_arg if exp_result in ["ConnCloseExc", "AnyExc"] else None
            ),
        )
        if exp_result == "success":
            user = Mock(name="authorized-user")
            self.connection.set_connection_user(user)
            self.connection._session = Mock(user=user)
        with (
            patch("server.ws_connection.HelloMessage", MockHelloMessage),
            patch("server.ws_connection.App", self.MockApp),
            patch("server.ws_connection.Message", MockMessage),
        ):
            if exp_result in ["AnyExc"]:
                with self.assertRaises(Exception):
                    await self.connection.start_connection(
                        authenticated_user=authenticated_user,
                    )
                result = None
            else:
                result = await self.connection.start_connection(
                    authenticated_user=authenticated_user,
                )

        self.connection.send_message.assert_awaited_once_with(mock_hello_message)
        if expected_authenticated_user is None:
            expected_authenticated_user = bool(authenticated_user)
        MockHelloMessage.assert_called_once_with(
            token="mockToken",
            status=self.MockApp.status,
            authenticated_user=True if expected_authenticated_user else None,
        )
        self.assertEqual(self.connection.authenticated_user, authenticated_user)
        self.connection._socket.recv.assert_awaited_once_with()
        MockMessage.assert_called_once_with(json_message=mock_message)
        if exp_result == "success":
            self.connection.handle_message.assert_awaited_once_with(
                mock_login_message, check_ses_token=False
            )
            self.connection.abort_connection.assert_not_awaited()
            self.assertTrue(result, "successful login expected")
        elif exp_result == "ConnCloseExc":
            self.connection.handle_message.assert_awaited_once_with(
                mock_login_message, check_ses_token=False
            )
            self.connection.abort_connection.assert_not_awaited()
            self.assertFalse(
                result, "login expected to be aborted by exception in handle_message"
            )
        elif exp_result == "AbortLogin":
            self.connection.handle_message.assert_not_awaited()
            self.connection.abort_connection.assert_awaited_once_with("Login expected")
            self.assertFalse(result, "login expected to be aborted")
        else:
            self.connection.handle_message.assert_awaited_once_with(
                mock_login_message, check_ses_token=False
            )
            self.connection.abort_connection.assert_not_awaited()
            self.assertEqual(exp_result, "AnyExc")
            self.assertFalse(result, "login expected to be unsuccessful")

    async def test_103a_start_connection_with_login(self):
        await self._103_start_connection("mockJSONlogin")

    async def test_103b_start_connection_without_login(self):
        await self._103_start_connection("mockJSONnoLogin")

    async def test_103c_start_connection_invalid_login(self):
        await self._103_start_connection(core.exceptions.WSConnectionClosed)

    async def test_103d_start_connection_exception(self):
        await self._103_start_connection(Exception)

    async def _104_abort_connection(self, args={}):
        mock_bye_message = Mock(name="mock_bye_message")
        MockByeMessage = Mock(name="ByeMessage", return_value=mock_bye_message)

        self.connection.send_message = AsyncMock(name="send_message")
        with (
            patch("server.ws_connection.ByeMessage", MockByeMessage),
            self.assertRaises(core.exceptions.WSConnectionClosed),
        ):
            await self.connection.abort_connection(**args)
        self.connection.send_message.assert_awaited_once_with(mock_bye_message)
        MockByeMessage.assert_called_once_with(
            token=args.get("token"),
            reason=args.get("reason"),
        )

    async def test_104a_abort_connection_no_args(self):
        await self._104_abort_connection()

    async def test_104b_abort_connection_with_reason(self):
        await self._104_abort_connection({"reason": "MockReason"})

    async def test_104c_abort_connection_with_token(self):
        await self._104_abort_connection({"token": "MockToken"})

    async def test_104d_abort_connection_with_all_args(self):
        await self._104_abort_connection({"token": "MockToken", "reason": "MockReason"})

    async def test_105a_handling_message_sends_response(self):
        mock_message = Mock(name="mock_message")
        mock_response = Mock(name="mock_response")
        mock_message.token = self.connection._token
        mock_message.handle_message = AsyncMock(
            name="handle_message", return_value=mock_response
        )

        self.connection.send_message = AsyncMock(name="send_message")

        await self.connection.handle_message(mock_message, check_ses_token=False)

        mock_message.handle_message.assert_awaited_once_with(self.connection)
        self.connection.send_message.assert_awaited_once_with(mock_response)

    async def test_105b_send_default_response_when_handle_message_returns_none(self):
        mock_message = Mock(name="mock_message")
        mock_message.token = self.connection._token
        mock_message.handle_message = AsyncMock(
            name="handle_message", return_value=None
        )

        self.connection.send_message = AsyncMock(name="send_message")

        await self.connection.handle_message(mock_message, check_ses_token=False)

        mock_message.handle_message.assert_awaited_once_with(self.connection)
        self.connection.send_message.assert_awaited_once()
        sent_message = self.connection.send_message.call_args[0][0]
        self.assertEqual(sent_message.token, self.connection._token)
        self.assertEqual(
            sent_message.message[MessageAttribute.WS_ATTR_PAYLOAD]["result_code"],
            RESULT_CODE.SUCCESS.value,
        )

    async def test_105c_unhandled_message_sends_default_error_response(self):
        mock_message = Mock(name="mock_message")
        mock_message.token = self.connection._token
        mock_message.handle_message = AsyncMock(
            name="handle_message", side_effect=Exception("Unhandled error")
        )

        self.connection.send_message = AsyncMock(name="send_message")

        with self.assertRaises(core.exceptions.WSConnectionClosed):
            await self.connection.handle_message(mock_message, check_ses_token=False)

        mock_message.handle_message.assert_awaited_once_with(self.connection)
        self.assertEqual(self.connection.send_message.await_count, 2)
        sent_message = self.connection.send_message.call_args_list[0].args[0]
        self.assertEqual(sent_message.token, self.connection._token)
        self.assertEqual(
            sent_message.message[MessageAttribute.WS_ATTR_PAYLOAD]["result_code"],
            RESULT_CODE.FAILURE.value,
        )

    async def test_105d_exception_on_response_raises(self):
        mock_message = Mock(name="mock_message")
        mock_message.token = self.connection._token
        mock_message.handle_message = AsyncMock(
            name="handle_message", return_value=Mock(name="mock_response")
        )

        self.connection.send_message = AsyncMock(
            name="send_message", side_effect=Exception("Send message error")
        )

        with self.assertRaises(Exception) as context:
            await self.connection.handle_message(mock_message, check_ses_token=False)

        self.assertEqual(str(context.exception), "Send message error")
