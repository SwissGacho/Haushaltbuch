"""A general message reporting the result of an incoming message when no specific result message is defined."""

from core.app_logging import (
    getLogger,
    Logger,
)

LOG: Logger = getLogger(__name__)

from server.ws_token import WSToken
from messages.message import Message, MessageType, MessageAttribute
from enum import Enum


# An enum defining result codes
class RESULT_CODE(Enum):
    FAILURE = 0
    SUCCESS = 1
    UNDEFINED = -100


class ResultMessage(Message):
    "A general message reporting the result of an incoming message when no specific result message is defined"

    def __init__(
        self,
        token: WSToken | None = None,
        status: str | None = None,
        message: str | None = None,
        result_code: RESULT_CODE = RESULT_CODE.UNDEFINED,
    ) -> None:
        super().__init__(token=token, status=status)
        self.add(
            {
                MessageAttribute.WS_ATTR_PAYLOAD: {
                    "message": message,
                    "result_code": result_code.value,
                },
            }
        )

    @classmethod
    def message_type(cls) -> MessageType:
        return MessageType.WS_TYPE_RESULT


class FailureMessage(ResultMessage):
    "A message indicating a failure result"

    def __init__(
        self,
        token: WSToken | None = None,
        status: str | None = None,
        message: str | None = None,
    ) -> None:
        super().__init__(
            token=token,
            status=status,
            message=message,
            result_code=RESULT_CODE.FAILURE,
        )


class SuccessMessage(ResultMessage):
    "A message indicating a successful result"

    def __init__(
        self,
        token: WSToken | None = None,
        status: str | None = None,
        message: str | None = None,
    ) -> None:
        super().__init__(
            token=token,
            status=status,
            message=message,
            result_code=RESULT_CODE.SUCCESS,
        )
