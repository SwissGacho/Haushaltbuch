import unittest
from unittest.mock import Mock, patch

from business_objects.bo_descriptors import BOStr
from business_objects.business_object_base import BOBase
from business_objects.persistent_business_object import PersistentBusinessObject
from messages.message import MessageAttribute
from messages.store_message import StoreMessage


class StoreMessageTestBO(PersistentBusinessObject):
    _table = "store_message_test"
    name = BOStr()


class TestStoreMessageRowVersion(unittest.IsolatedAsyncioTestCase):
    async def test_store_message_uses_payload_row_version(self):
        StoreMessageTestBO._data_objects.clear()
        stored_versions = []

        async def store(bo, session=None):
            stored_versions.append(bo.row_version)

        async def business_values_as_dict(bo, session=None):
            return {"row_version": bo.row_version}

        message = StoreMessage(
            **{
                MessageAttribute.WS_ATTR_OBJECT: StoreMessageTestBO._name(),
                MessageAttribute.WS_ATTR_INDEX: 17,
                MessageAttribute.WS_ATTR_PAYLOAD: {
                    "row_version": 4,
                    "name": "updated",
                },
            }
        )
        connection = Mock(session=Mock())
        with (
            patch.object(
                BOBase,
                "get_business_object_by_name",
                return_value=StoreMessageTestBO,
            ),
            patch.object(StoreMessageTestBO, "store", new=store),
            patch.object(
                StoreMessageTestBO,
                "business_values_as_dict",
                new=business_values_as_dict,
            ),
        ):
            response = await message.handle_message(connection)

        self.assertEqual(stored_versions, [4])
        self.assertEqual(
            response.message[MessageAttribute.WS_ATTR_PAYLOAD], {"row_version": 4}
        )
