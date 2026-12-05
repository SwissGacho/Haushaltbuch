"""This message is sent by the frontend when
a business object should be persisted in the database."""

from core.app_logging import (
    getLogger,
    log_exit,
    Logger,
    redact,
    DEBUG,
    VERBOSE_DEBUG,
    pprint_lines,
    redact_truncate,
)

LOG: Logger = getLogger(__name__)

STORE_RETRY_COUNT = 3

from business_objects.business_object_base import BOBase
from messages.message import Message, MessageAttribute, MessageType
from messages.bo_message import ObjectMessage
from server.ws_connection_base import WSConnectionBase


class StoreMessage(Message):
    "Business object to be stored in the DB"

    @classmethod
    def message_type(cls) -> MessageType:
        return MessageType.WS_TYPE_STORE

    async def handle_message(
        self, connection: WSConnectionBase
    ) -> None | ObjectMessage:
        "Handle a StoreMessage"
        if LOG.isEnabledFor(VERBOSE_DEBUG):
            LOG.debug("StoreMessage.handle_message:")
            for line in pprint_lines(self.message):
                LOG.log(VERBOSE_DEBUG, f" -  {line}")
        elif LOG.isEnabledFor(DEBUG):
            LOG.debug(f"StoreMessage.handle_message: {redact_truncate(self.message)}")
        object_type_name = self.message.get(MessageAttribute.WS_ATTR_OBJECT)
        bo_type = BOBase.get_business_object_by_name(str(object_type_name))
        bo_id = self.message.get(MessageAttribute.WS_ATTR_INDEX)

        affected_bo = bo_type(bo_id=bo_id)

        # If there's a payload, update the affected_bo with the new values
        payload = self.message.get(MessageAttribute.WS_ATTR_PAYLOAD, {})
        if not isinstance(payload, dict):
            raise ValueError("Payload of an ObjectMessage must be a JSON object")
        for key, value in payload.items():
            if key in ("id", "bo_name", "last_updated"):
                LOG.warning(
                    f"StoreMessage.handle_message: Ignoring read-only attribute '{key}' "
                    f"for business object '{bo_type.__name__}'"
                )
            elif key in bo_type.attributes_as_dict().keys():
                setattr(affected_bo, key, value)
            else:
                LOG.warning(
                    f"StoreMessage.handle_message: Ignoring unknown attribute '{key}' "
                    f"for business object '{bo_type.__name__}'"
                )

        tries = 0
        while tries < STORE_RETRY_COUNT:
            try:
                await affected_bo.store(connection.session if connection else None)
                break
            except Exception as e:
                tries += 1
                if tries >= STORE_RETRY_COUNT:
                    raise
                LOG.warning(
                    f"StoreMessage.handle_message: Retry {tries}/{STORE_RETRY_COUNT} for business object '{bo_type.__name__}' due to error: {e}"
                )
        else:
            raise RuntimeError(
                f"StoreMessage.handle_message: Failed to store business object '{bo_type.__name__}' after {STORE_RETRY_COUNT} attempts"
            )

        # Send a response message back to the frontend with the new id of the stored business object
        response_message = ObjectMessage(
            object_type=bo_type,
            index=affected_bo.id,
            payload=await affected_bo.business_values_as_dict(
                session=connection.session if connection else None
            ),
        )
        return response_message


log_exit(LOG)
