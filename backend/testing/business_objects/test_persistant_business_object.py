"""Test suite for Business Objects Base"""

import datetime
import inspect
import json
import unittest
from unittest import mock
from unittest.mock import ANY, DEFAULT, Mock, AsyncMock, patch, call

from business_objects.bo_mixins.specializing import Specializing
from business_objects.bo_semantic_role import BOSemanticRole
from business_objects.business_attribute_base import BaseFlag
from business_objects.persistent_business_object import (
    PersistentBusinessObject,
)
from business_objects.bo_mixins.bo_mixin import MixinBase
from business_objects.bo_descriptors import (
    BOStr,
    BODescriptorList,
    BORelation,
    BOColumnConstraint,
    BOBaseBase,
)

MOCK_TAB1 = "mock_table"
MOCK_TAB2 = "mockpersistentbo2s"


class MockPersistentBO1(PersistentBusinessObject):
    _table = MOCK_TAB1


class MockPersistentBO2(PersistentBusinessObject):
    mock_attr1 = BOStr()
    mock_attr2 = BORelation(MockPersistentBO1)
    mock_attr3 = BODescriptorList()

    def __init__(
        self,
        bo_name=None,
        bo_id=None,
        last_updated=None,
        mock_attr1="mockk attriubute 1",
        mock_attr2=None,
        mock_attr3=[],
    ) -> None:
        super().__init__(bo_id=bo_id, last_updated=last_updated)
        self.bo_name = bo_name
        self.mock_attr1 = mock_attr1
        self.mock_attr2 = mock_attr2
        self.mock_attr3 = mock_attr3

    def __eq__(self, other: PersistentBusinessObject) -> bool:
        """This is only for testing purposes and assumes that the _data dict contains all relevant attributes of the BO"""
        return {k: v for k, v in self._data.items()} == {
            k: v for k, v in other._data.items()
        }

    __hash__ = PersistentBusinessObject.__hash__


class MockPersistentBOWithDefaultMixin(MixinBase, PersistentBusinessObject):
    pass


class MockAttrDesc:
    def __init__(self, name, data_type, constraint, constraint_values):
        self.name = name
        self.data_type = data_type
        self.constraint = constraint
        self.constraint_values = constraint_values


mock_attr_desc = [
    MockAttrDesc(
        "bo_name",
        str,
        BOColumnConstraint.BOC_NONE,
        {"semantic_role": BOSemanticRole.RAW},
    ),
    MockAttrDesc(
        "id", int, BOColumnConstraint.BOC_PK_INC, {"semantic_role": BOSemanticRole.RAW}
    ),
    MockAttrDesc(
        "last_updated",
        datetime.datetime,
        BOColumnConstraint.BOC_DEFAULT_CURR | BOColumnConstraint.BOC_ON_UPDATE_CURR,
        {"semantic_role": BOSemanticRole.RAW},
    ),
    MockAttrDesc(
        "row_version",
        int,
        BOColumnConstraint.BOC_NOT_NULL | BOColumnConstraint.BOC_DEFAULT,
        {"semantic_role": BOSemanticRole.RAW, "default": 1},
    ),
    MockAttrDesc(
        "mock_attr1",
        str,
        BOColumnConstraint.BOC_NONE,
        {"semantic_role": BOSemanticRole.RAW},
    ),
    MockAttrDesc(
        "mock_attr2",
        BOBaseBase,
        BOColumnConstraint.BOC_FK,
        {"semantic_role": BOSemanticRole.RAW, "relation": MockPersistentBO1},
    ),
    MockAttrDesc(
        "mock_attr3",
        list,
        BOColumnConstraint.BOC_NONE,
        {"semantic_role": BOSemanticRole.RAW},
    ),
]

mock_bo2_as_dict = {a.name: a.data_type for a in mock_attr_desc}
mock_bo2_constr_vals = {a.name: a.constraint_values for a in mock_attr_desc}


class Test_100_Persistent_Business_Object_classmethods(
    unittest.IsolatedAsyncioTestCase
):

    async def test_101_convert_from_db(self):
        converter = MockPersistentBO2()

        none_type = await converter.convert_from_db(None, str, {})
        self.assertIsNone(none_type)

        test_date_str = "2023-08-15"
        date_type = await converter.convert_from_db(test_date_str, datetime.date, {})
        self.assertEqual(datetime.date.fromisoformat(test_date_str), date_type)

        test_date_time_str = "2023-08-15T14:30:00+00:00"
        date_time_type = await converter.convert_from_db(
            test_date_time_str, datetime.datetime, {}
        )

        # We need to compare to the actual datetime.fromisoformat result, because the timezone conversion may vary
        # This is probably preferable to mocking datetime.fromisoformat, since we don't want to test whether the method under test uses it
        self.assertEqual(
            datetime.datetime.fromisoformat(test_date_time_str), date_time_type
        )

        test_dict = {"key1": "value1", "key2": 2}
        test_list = [1, 2, 3, "four"]
        dict_type = await converter.convert_from_db(json.dumps(test_dict), dict, {})
        self.assertEqual(str(test_dict), str(dict_type))
        list_type = await converter.convert_from_db(json.dumps(test_list), list, {})
        self.assertEqual(str(test_list), str(list_type))

        relation_obj = MockPersistentBO1(bo_id=2)
        db_conn = Mock(name="db_conn")
        with patch.object(
            MockPersistentBO1,
            "get_matching_objects",
            new=AsyncMock(return_value=[relation_obj]),
        ) as mock_get_matching_objects:
            relation_type = await converter.convert_from_db(
                2,
                BOBaseBase,
                {"relation": MockPersistentBO1},
                db_conn=db_conn,
            )
        mock_get_matching_objects.assert_awaited_once_with({"id": 2}, db_conn=db_conn)
        self.assertIs(relation_obj, relation_type)

        class MockFlag(BaseFlag):
            FLAG_VALUE = 1

        flag_type = await converter.convert_from_db(
            "flag_value", MockFlag, {"flag_type": MockFlag}
        )
        self.assertEqual(MockFlag.FLAG_VALUE, flag_type)

    async def test_101_convert_from_db_self_relation_skips_lookup(self):
        converter = MockPersistentBO2(bo_id=17)
        with patch.object(
            MockPersistentBO2,
            "get_matching_objects",
            new=AsyncMock(return_value=[]),
        ) as mock_get_matching_objects:
            relation_type = await converter.convert_from_db(
                17,
                BOBaseBase,
                {"relation": MockPersistentBO2},
            )

        mock_get_matching_objects.assert_not_awaited()
        self.assertIsInstance(relation_type, MockPersistentBO2)
        self.assertEqual(relation_type.id, 17)

    async def test_102_sql_create_table(self):
        mock_sql = Mock(name="mock_sql")
        mock_sql.create_table = Mock(return_value=mock_sql)
        mock_sql.column = Mock()
        mock_sql.execute = AsyncMock()
        mock_tx = AsyncMock(name="mock_transaction")
        mock_tx.__aenter__ = AsyncMock(return_value=mock_tx)
        mock_tx.__aexit__ = AsyncMock(return_value=False)
        mock_tx.sql = Mock(return_value=mock_sql)
        MockSQLTx = Mock(name="MockSQL", return_value=mock_tx)

        with patch(
            "business_objects.persistent_business_object.SQLTransaction",
            new=MockSQLTx,
        ):
            await MockPersistentBO2.sql_create_table()

        MockSQLTx.assert_called_once_with()
        mock_tx.__aenter__.assert_awaited_once_with()
        mock_tx.__aexit__.assert_awaited_once_with(None, None, None)
        mock_sql.create_table.assert_called_once_with(MOCK_TAB2)
        exp_arglist = [
            (
                call(
                    name=a.name,
                    data_type=a.data_type,
                    constraint=a.constraint,
                    **a.constraint_values,
                )
            )
            for a in mock_attr_desc
        ]
        self.assertEqual(mock_sql.column.call_args_list, exp_arglist)
        mock_sql.execute.assert_awaited_once_with()

    async def test_102_count_rows(self):
        mock_fetch_result = {"count": 47}
        mock_conditions = "{mock conditions}"
        mock_cursor = Mock(name="mock_cursor")
        mock_cursor.fetchone = AsyncMock(return_value=mock_fetch_result)
        mock_sql = Mock(name="mock_sql")
        mock_sql.execute = AsyncMock(return_value=mock_cursor)
        mock_sql.select = Mock(return_value=mock_sql)
        mock_sql.from_ = Mock(return_value=mock_sql)
        mock_sql.where = Mock(return_value=mock_sql)
        mock_sql.__aenter__ = AsyncMock(return_value=mock_sql)
        mock_sql.__aexit__ = AsyncMock(return_value=None)
        MockSQL = Mock(name="MockSQL", return_value=mock_sql)
        db_conn = Mock(name="db_conn")

        with (
            patch("business_objects.persistent_business_object.SQL", new=MockSQL),
            patch("business_objects.persistent_business_object.Filter") as MockFilter,
            patch(
                "business_objects.persistent_business_object.MixinBase.specialist_conditions",
                return_value=[],
            ),
        ):
            result = await MockPersistentBO2.count_rows(
                mock_conditions, db_conn=db_conn
            )
        MockSQL.assert_called_once_with(db_conn)
        mock_sql.__aenter__.assert_awaited_once_with()
        mock_sql.__aexit__.assert_awaited_once_with(None, None, None)
        mock_sql.select.assert_called_once_with(["count(*) as count"])
        mock_sql.from_.assert_called_once_with(MOCK_TAB2)
        MockFilter.assert_called_once_with(mock_conditions)
        mock_sql.where.assert_called_once_with(MockFilter())
        mock_sql.execute.assert_awaited_once_with()
        mock_cursor.fetchone.assert_awaited_once_with()
        self.assertEqual(result, mock_fetch_result["count"])

    async def test_103_get_matching_ids(self):
        mock_conditions = "{mock conditions}"
        mock_result = [1, 99]
        mock_fetch_result = [{"id": i} for i in mock_result]
        mock_cursor = Mock(name="mock_cursor")
        mock_cursor.fetchall = AsyncMock(return_value=mock_fetch_result)
        mock_sql = Mock(name="mock_sql")
        mock_sql.execute = AsyncMock(return_value=mock_cursor)
        mock_sql.select = Mock(return_value=mock_sql)
        mock_sql.from_ = Mock(return_value=mock_sql)
        mock_sql.where = Mock(return_value=mock_sql)
        mock_sql.__aenter__ = AsyncMock(return_value=mock_sql)
        mock_sql.__aexit__ = AsyncMock(return_value=None)
        MockSQL = Mock(name="MockSQL", return_value=mock_sql)
        db_conn = Mock(name="db_conn")

        with (
            patch("business_objects.persistent_business_object.SQL", new=MockSQL),
            patch("business_objects.persistent_business_object.Filter") as MockFilter,
            patch(
                "business_objects.persistent_business_object.MixinBase.specialist_conditions",
                return_value=[],
            ),
        ):
            result = await MockPersistentBO2.get_matching_ids(
                mock_conditions, db_conn=db_conn
            )
        MockSQL.assert_called_once_with(db_conn)
        mock_sql.__aenter__.assert_awaited_once_with()
        mock_sql.__aexit__.assert_awaited_once_with(None, None, None)
        mock_sql.select.assert_called_once_with(["id"])
        mock_sql.from_.assert_called_once_with(MOCK_TAB2)
        MockFilter.assert_called_once_with(mock_conditions)
        mock_sql.where.assert_called_once_with(MockFilter())
        mock_sql.execute.assert_awaited_once_with()
        mock_cursor.fetchall.assert_awaited_once_with()
        self.assertEqual(result, mock_result)

    async def _104_get_matching_objects(self, attributes=None, db_conn=None):
        mock_conditions = "{mock conditions}"
        if attributes:
            mock_cols = [a for a in attributes if a in mock_bo2_as_dict]
            if "id" not in mock_cols:
                mock_cols.append("id")
            if "row_version" not in mock_cols:
                mock_cols.append("row_version")
        else:
            mock_cols = attributes

        def mock_row(row_id, row_version, relation_id, list_value):
            values = {
                "bo_name": "mockpersistentbo2",
                "id": row_id,
                "last_updated": "12341231 123456",
                "row_version": row_version,
                "mock_attr1": "mock_attr1",
                "mock_attr2": MockPersistentBO1(bo_id=relation_id),
                "mock_attr3": list_value,
            }
            return {key: values[key] for key in (mock_cols or values)}

        mock_fetch_result = [
            mock_row(1, 3, 2, [1, 11]),
            mock_row(9, 4, 8, [99, 99]),
        ]
        mock_result = []
        for row in mock_fetch_result:
            target = MockPersistentBO2(
                bo_id=row.get("id"),
                **{
                    a: v
                    for a, v in row.items()
                    if a not in ("id", "row_version")
                },
            )
            target.row_version = row.get("row_version")
            mock_result.append(target)
        mock_cursor = Mock(name="mock_cursor")
        mock_cursor.fetchall = AsyncMock(return_value=mock_fetch_result)
        mock_sql = Mock(name="mock_sql")
        mock_sql.execute = AsyncMock(return_value=mock_cursor)
        mock_sql.select = Mock(return_value=mock_sql)
        mock_sql.from_ = Mock(return_value=mock_sql)
        mock_sql.where = Mock(return_value=mock_sql)
        mock_convert_from_db = AsyncMock(
            name="convert_from_db",
            side_effect=lambda value, typ, subtyp, db_conn=None: value,
        )

        MockSQL = Mock(name="MockSQL", return_value=mock_sql)
        mock_sql.__aenter__ = AsyncMock(return_value=mock_sql)
        mock_sql.__aexit__ = AsyncMock(return_value=None)

        mock_get_business_object_by_name = Mock(
            name="get_business_object_by_name", return_value=MockPersistentBO2
        )

        with (
            patch("business_objects.persistent_business_object.SQL", new=MockSQL),
            patch("business_objects.persistent_business_object.Filter") as MockFilter,
            patch(
                "business_objects.persistent_business_object.MixinBase.specialist_conditions",
                return_value=[],
            ),
            patch(
                "business_objects.persistent_business_object.PersistentBusinessObject.convert_from_db",
                new=mock_convert_from_db,
            ),
            patch(
                "business_objects.persistent_business_object.BOBase.get_business_object_by_name",
                new=mock_get_business_object_by_name,
            ),
        ):
            result = await MockPersistentBO2.get_matching_objects(
                mock_conditions, mock_cols, db_conn=db_conn
            )
        MockSQL.assert_called_once_with(db_conn)
        mock_sql.__aenter__.assert_awaited_once_with()
        mock_sql.__aexit__.assert_awaited_once_with(None, None, None)
        mock_sql.select.assert_called_once_with(mock_cols if mock_cols else None)
        mock_sql.from_.assert_called_once_with(MOCK_TAB2)
        MockFilter.assert_called_once_with(mock_conditions)
        mock_sql.where.assert_called_once_with(MockFilter())
        mock_sql.execute.assert_awaited_once_with()
        mock_cursor.fetchall.assert_awaited_once_with()
        convert_args = [
            call(
                value,
                mock_bo2_as_dict[key],
                mock_bo2_constr_vals[key],
                db_conn=db_conn,
            )
            for row in mock_fetch_result
            for key, value in row.items()
            if key != "id"
        ]
        self.assertEqual(
            mock_convert_from_db.await_count, len(convert_args), "attributes converted"
        )
        self.assertEqual(mock_convert_from_db.await_args_list, convert_args)
        self.assertEqual(result, mock_result)

    async def test_104_get_matching_objects(self):
        await self._104_get_matching_objects()
        await self._104_get_matching_objects([])
        await self._104_get_matching_objects(["mock_attr1", "mock_attr3"])
        await self._104_get_matching_objects(db_conn=Mock(name="db_conn"))


class Test_200_BOBase_access(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        MockPersistentBO2._loaded_instances.clear()  # type: ignore
        MockPersistentBO2._data_objects.clear()  # type: ignore
        self.mock_bo = MockPersistentBO2()
        self.mock_sql = AsyncMock(name="mock_sql")
        self.mock_sql.__aenter__ = AsyncMock(return_value=self.mock_sql)
        self.mock_sql.__aexit__ = AsyncMock(return_value=None)
        self.mock_cursor = AsyncMock(name="mock_cursor")
        self.FETCH_RESULT = {
            "bo_name": "mock persistent bo 2",
            "id": 33,
            "last_updated": "1990-01-31 17:38",
            "row_version": 2,
            "mock_attr1": "mick mack",
            "mock_attr2": None,
            "mock_attr3": ["a", "b", "c"],
        }
        self.mock_cursor.fetchone = AsyncMock(return_value=self.FETCH_RESULT)
        self.mock_sql.execute = AsyncMock(return_value=self.mock_cursor)
        self.mock_sql.commit = AsyncMock()
        self.mock_sql.rollback = AsyncMock()
        self.mock_sql.select = Mock(return_value=self.mock_sql)
        self.mock_sql.from_ = Mock(return_value=self.mock_sql)
        self.mock_sql.where = Mock(return_value=self.mock_sql)
        self.mock_sql.insert = Mock(return_value=self.mock_sql)
        self.mock_sql.update = Mock(return_value=self.mock_sql)
        self.mock_sql.rows = Mock(return_value=self.mock_sql)
        self.mock_sql.returning = Mock(return_value=self.mock_sql)
        self.mock_sql.assignment = Mock(return_value=self.mock_sql)
        self.mock_subsql = Mock(name="mock_subsql")
        self.mock_subsql.select = Mock(return_value=self.mock_subsql)
        self.mock_subsql.from_ = Mock(return_value=self.mock_subsql)
        self.mock_subsql.where = Mock(return_value=self.mock_subsql)
        self.MockSQL = Mock(
            name="MockSQL", side_effect=[self.mock_sql, self.mock_subsql]
        )

        self.mock_conn = Mock(name="mock_conn")
        self.mock_tx = AsyncMock(name="mock_transaction")
        self.mock_tx.__aenter__ = AsyncMock(return_value=self.mock_tx)
        self.mock_tx.__aexit__ = AsyncMock(return_value=False)
        self.mock_tx.connection = self.mock_conn
        self.mock_tx.add_after_commit = AsyncMock()
        self.mock_tx.add_after_rollback = AsyncMock()
        self.MockSQLTx = Mock(name="MockSQL", return_value=self.mock_tx)

    async def test_201_fetch_none(self):
        with (
            patch("business_objects.persistent_business_object.SQL", new=self.MockSQL),
            patch(
                "business_objects.persistent_business_object.PersistentBusinessObject.fetch_self"
            ) as mock_fetch_self,
        ):
            self.mock_bo._assign_id(None)
            result = await self.mock_bo.fetch()
            self.MockSQL.assert_not_called()
            mock_fetch_self.assert_not_awaited()
            self.assertIs(result, self.mock_bo)

    async def test_201_fetch_none_with_default_mixin_returns_without_sql(self):
        target = MockPersistentBOWithDefaultMixin(bo_id=None)
        target._assign_id(None)
        with patch("business_objects.persistent_business_object.SQL", new=self.MockSQL):
            result = await target.fetch()

        self.MockSQL.assert_not_called()
        self.assertIs(result, target)

    async def _202_fetch(
        self, patch_exp, exp_params, newest=DEFAULT, transaction=False
    ):
        with (
            patch("business_objects.persistent_business_object.SQL", new=self.MockSQL),
            patch(
                "business_objects.persistent_business_object.SQLTransaction",
                new=self.MockSQLTx,
            ),
            patch(
                "business_objects.persistent_business_object." + patch_exp
            ) as MockExp,
            patch(
                "business_objects.persistent_business_object.SQLSubquery"
            ) as MockSubquery,
            patch(
                "business_objects.persistent_business_object.MixinBase.specialist_conditions",
                return_value=[],
            ),
        ):
            MockSubquery.return_value = self.mock_subsql
            fetch_kwargs = {"transaction": self.mock_tx} if transaction else {}
            if newest == DEFAULT:
                result = await self.mock_bo.fetch(**fetch_kwargs)
            else:
                result = await self.mock_bo.fetch(newest=newest, **fetch_kwargs)

            if newest and newest is not DEFAULT:
                MockSubquery.assert_called_once_with(self.mock_subsql)
                self.mock_subsql.select.assert_called_once_with(["MAX(id) as max_id"])
                self.mock_subsql.from_.assert_called_once_with(MOCK_TAB2)
                self.mock_subsql.where.assert_not_called()
                self.assertEqual(
                    self.MockSQL.call_args_list,
                    [call(connection=self.mock_conn), call()],
                )
            else:
                MockSubquery.assert_not_called()
                self.MockSQL.assert_called_once_with(connection=self.mock_conn)
            if transaction:
                self.MockSQLTx.assert_not_called()
            else:
                self.MockSQLTx.assert_called_once_with()
                self.mock_tx.__aenter__.assert_awaited_once_with()
                self.mock_tx.__aexit__.assert_awaited_once_with(None, None, None)
            self.mock_sql.select.assert_called_once_with([], True)
            self.mock_sql.from_.assert_called_once_with(MOCK_TAB2)
            self.mock_sql.where.assert_called_once_with(MockExp.return_value)
            MockExp.assert_called_once_with(*exp_params)
            self.mock_sql.execute.assert_awaited_once_with()
            self.mock_cursor.fetchone.assert_awaited_once_with()
            self.assertIs(result, self.mock_bo)
            for attr in mock_bo2_as_dict:
                if isinstance(result._data[attr], datetime.datetime):
                    self.assertEqual(
                        result._data[attr],
                        datetime.datetime.fromisoformat(self.FETCH_RESULT[attr])
                        .replace(tzinfo=datetime.UTC)
                        .astimezone(),
                    )
                else:
                    self.assertEqual(
                        result._data[attr], self.FETCH_RESULT[attr], "attribute result"
                    )
                    if isinstance(result._data[attr], (dict, list)):
                        self.assertIsNot(
                            result._data[attr],
                            self.FETCH_RESULT[attr],
                            "structured attribute result",
                        )
            self.assertIs(result._data.db_data, self.FETCH_RESULT, "_db_data")

    async def test_202_fetch_no_param(self):
        REQ_ID = 19
        self.mock_bo._assign_id(REQ_ID)
        await self._202_fetch("Eq", ("id", REQ_ID))

    async def test_202_fetch_with_transaction(self):
        REQ_ID = 19
        self.mock_bo._assign_id(REQ_ID)
        await self._202_fetch("Eq", ("id", REQ_ID), transaction=True)

    async def test_202_fetch_newest(self):
        await self._202_fetch("Eq", ("id", self.mock_subsql), newest=True)

    async def test_202_business_values_as_dict_with_transaction(self):
        session = Mock(name="session")
        transaction = Mock(name="transaction")
        expected_values = {"mock_attr1": "value"}
        self.mock_bo.fetch = AsyncMock(name="fetch")

        with patch(
            "business_objects.business_object_base.BOBase.business_values_as_dict",
            new=AsyncMock(return_value=expected_values),
        ) as mock_business_values_as_dict:
            result = await self.mock_bo.business_values_as_dict(
                session=session, transaction=transaction
            )

        self.mock_bo.fetch.assert_awaited_once_with(
            self.mock_bo.id, session=session, transaction=transaction
        )
        mock_business_values_as_dict.assert_awaited_once_with(session=session)
        self.assertIs(expected_values, result)

    async def test_203_store_insert(self):
        self.mock_bo.insert_self = AsyncMock(name="_insert_self")
        self.mock_bo.update_self = AsyncMock(name="_update_self")
        session = Mock(name="session")

        with patch(
            "business_objects.persistent_business_object.SQLTransaction",
            new=self.MockSQLTx,
        ):
            await self.mock_bo.store(session=session)

        self.MockSQLTx.assert_called_once_with()
        self.mock_tx.__aenter__.assert_awaited_once_with()
        self.mock_tx.__aexit__.assert_awaited_once_with(None, None, None)
        self.mock_bo.insert_self.assert_awaited_once_with(
            transaction=self.mock_tx, session=session
        )
        self.mock_bo.update_self.assert_not_awaited()

    async def test_203_store_update_self(self):
        self.mock_bo.insert_self = AsyncMock(name="_insert_self")
        expected_old_values = {"some_attr": "old value"}
        self.mock_bo.update_self = AsyncMock(
            name="_update_self", return_value=expected_old_values
        )
        self.mock_bo._notify_store = AsyncMock(name="_notify_store")
        self.mock_bo._assign_id(77)
        session = Mock(name="session")
        # mock_partial = Mock(name="partial")
        with (
            patch(
                "business_objects.persistent_business_object.SQLTransaction",
                new=self.MockSQLTx,
            ),
            patch(
                "business_objects.persistent_business_object.partial"
            ) as mock_partial,
        ):
            await self.mock_bo.store(session=session)

        self.MockSQLTx.assert_called_once_with()
        self.mock_tx.__aenter__.assert_awaited_once_with()
        self.mock_tx.__aexit__.assert_awaited_once_with(None, None, None)
        self.mock_bo.insert_self.assert_not_awaited()
        self.mock_bo.update_self.assert_awaited_once_with(
            transaction=self.mock_tx, session=session
        )
        mock_partial.assert_called_once_with(
            self.mock_bo._notify_store, session, old_values=expected_old_values
        )
        self.mock_tx.add_after_commit.assert_called_once_with(
            mock_partial(), description=ANY
        )

    async def test_203_store_uses_provided_transaction(self):
        self.mock_bo.insert_self = AsyncMock(name="_insert_self")
        transaction = self.mock_tx
        session = Mock(name="session")

        with patch(
            "business_objects.persistent_business_object.SQLTransaction",
            new=self.MockSQLTx,
        ):
            await self.mock_bo.store(session=session, transaction=transaction)

        self.MockSQLTx.assert_not_called()
        transaction.__aenter__.assert_not_awaited()
        transaction.__aexit__.assert_not_awaited()
        self.mock_bo.insert_self.assert_awaited_once_with(
            transaction=self.mock_tx, session=session
        )

    async def test_203a_store_with_mixin_propagates_old_values(self):
        """Regression test: when a store_mixin is present, store() must capture its
        awaited return value"""
        target = MockPersistentBOWithDefaultMixin(bo_id=77)
        expected_old_values = {"some_attr": "old value"}
        target.store_mixin = AsyncMock(
            name="_store_mixin", return_value=expected_old_values
        )
        target.insert_self = AsyncMock(name="_insert_self")
        target.update_self = AsyncMock(name="_update_self")
        target._notify_store = AsyncMock(name="_notify_store")

        session = Mock(name="session")

        with (
            patch(
                "business_objects.persistent_business_object.SQLTransaction",
                new=self.MockSQLTx,
            ),
            patch(
                "business_objects.persistent_business_object.partial"
            ) as mock_partial,
        ):
            await target.store(session=session)

        self.MockSQLTx.assert_called_once_with()
        target.store_mixin.assert_awaited_once_with(
            transaction=self.mock_tx, session=session
        )
        target.insert_self.assert_not_awaited()
        target.update_self.assert_not_awaited()
        mock_partial.assert_called_once_with(
            target._notify_store, session, old_values=expected_old_values
        )
        self.mock_tx.add_after_commit.assert_called_once_with(
            mock_partial(), description=ANY
        )
        # target._notify_store.assert_awaited_once_with(
        #     session, old_values=expected_old_values
        # )

    async def _204_insert_self(
        self, mock_attr1="micki mock", mock_attr3=[], **mock_attrs
    ):
        mock_attrs |= {"mock_attr1": mock_attr1, "mock_attr3": mock_attr3}
        mock_attrs |= {"bo_name": "mockpersistentbo2"}
        session = Mock(name="session")
        with (
            patch("business_objects.persistent_business_object.SQL", new=self.MockSQL),
            patch(
                "business_objects.persistent_business_object.SQLTransaction",
                new=self.MockSQLTx,
            ),
        ):
            mock_bo = MockPersistentBO2(**mock_attrs)
            mock_bo.fetch = AsyncMock(name="fetch")

            await mock_bo.insert_self(transaction=self.mock_tx, session=session)

            self.MockSQLTx.assert_not_called()
            self.MockSQL.assert_called_once_with(connection=self.mock_tx.connection)
            self.mock_sql.insert.assert_called_once_with(MOCK_TAB2)
            self.mock_sql.rows.assert_called_once_with(
                [(a, mock_attrs[a]) for a in mock_bo2_as_dict if a in mock_attrs]
            )
            self.mock_sql.returning.assert_called_once_with("id")
            self.mock_sql.execute.assert_awaited_once_with()
            self.mock_cursor.fetchone.assert_awaited_once_with()
            self.assertEqual(mock_bo.id, self.FETCH_RESULT["id"])
            mock_bo.fetch.assert_awaited_once_with(
                transaction=self.mock_tx, id=mock_bo.id, session=session
            )

    async def test_204a_insert_self(self):
        with self.assertRaises(ValueError):
            self.mock_bo._assign_id(77)
            self.assertEqual(self.mock_bo.id, 77)
            await self.mock_bo.insert_self(transaction=self.mock_tx)

    async def test_204b_insert_self(self):
        await self._204_insert_self()

    async def test_204c_insert_self(self):
        mock_bo1 = MockPersistentBO1()
        await self._204_insert_self(mock_attr2=mock_bo1)

    async def test_204d_insert_self_rollback_restores_data(self):
        """Rolling back an insert restores the data snapshot taken before the insert"""
        callbacks = []
        self.mock_tx.add_after_rollback = Mock(
            side_effect=lambda cb, *a, **kw: callbacks.append(cb)
        )
        bo = MockPersistentBO2(mock_attr1="micki mock", mock_attr3=["a"])
        data_object = bo._data
        original = dict(data_object.items())
        original_db_data = dict(data_object.db_data)

        async def fake_fetch(transaction, id, session=None):
            data_object["mock_attr1"] = "changed by fetch"
            data_object.db_data = {"mock_attr1": "db value"}

        bo.fetch = AsyncMock(name="fetch", side_effect=fake_fetch)
        with patch("business_objects.persistent_business_object.SQL", new=self.MockSQL):
            await bo.insert_self(transaction=self.mock_tx)

        self.assertEqual(bo.id, self.FETCH_RESULT["id"])
        self.assertEqual(data_object["mock_attr1"], "changed by fetch")

        for callback in reversed(callbacks):
            result = callback()
            if inspect.isawaitable(result):
                await result

        self.assertIs(bo._data, data_object)
        self.assertEqual(dict(data_object.items()), original)
        self.assertEqual(data_object.db_data, original_db_data)
        self.assertIsNone(bo.id)

    async def test_204e_insert_self_rollback_snapshot_is_independent(self):
        """The snapshot is a deep copy: later changes to mutable values don't leak in"""
        callbacks = []
        self.mock_tx.add_after_rollback = Mock(
            side_effect=lambda cb, *a, **kw: callbacks.append(cb)
        )
        bo = MockPersistentBO2(mock_attr1="micki mock", mock_attr3=["a"])
        bo.fetch = AsyncMock(name="fetch")
        with patch("business_objects.persistent_business_object.SQL", new=self.MockSQL):
            await bo.insert_self(transaction=self.mock_tx)
        bo._data["mock_attr3"].append("b")

        for callback in reversed(callbacks):
            result = callback()
            if inspect.isawaitable(result):
                await result

        self.assertEqual(bo._data["mock_attr3"], ["a"])

    async def _205_update_self(self, exception=False, rowcount=1):
        self.mock_bo.row_version = 2
        self.mock_bo._data.db_data["row_version"] = 2
        mock_rowcount = AsyncMock(name="rowcount", return_value=rowcount)
        if not exception:
            self.mock_cursor.rowcount = mock_rowcount()
        mock_convert_from_db = AsyncMock(
            name="convert_from_db",
            side_effect=[
                self.mock_bo._data._db_data.get(a)
                for a in mock_bo2_as_dict
                if a != "id"
            ],
        )
        session = Mock(name="session")
        with (
            patch("business_objects.persistent_business_object.SQL", new=self.MockSQL),
            patch(
                "business_objects.persistent_business_object.SQLTransaction",
                new=self.MockSQLTx,
            ),
            patch("business_objects.persistent_business_object.Value") as MockValue,
            patch("business_objects.persistent_business_object.Eq") as MockEq,
            patch(
                "business_objects.persistent_business_object.PersistentBusinessObject.convert_from_db",
                new=mock_convert_from_db,
            ),
            patch(
                "business_objects.persistent_business_object.datetime"
            ) as mock_datetime,
            patch(
                "business_objects.persistent_business_object.ColumnName"
            ) as MockColumnName,
            patch("business_objects.persistent_business_object.And") as MockAnd,
        ):
            # Mock returns
            MockValue.return_value = "mock_value"
            MockColumnName.return_value = "mock_column_name"

            convert_args = [
                call(
                    self.mock_bo._data.db_data.get(a),
                    mock_bo2_as_dict[a],
                    mock_bo2_constr_vals[a],
                    db_conn=self.mock_conn,
                )
                for a in mock_bo2_as_dict
                if a not in ("bo_name", "id")
            ]
            self.mock_bo.attributes_as_dict = Mock(
                name="attributes_as_dict", return_value=mock_bo2_as_dict
            )
            self.mock_bo.attribute_descriptions = Mock(
                name="attribute_descriptions", return_value=mock_attr_desc
            )
            new_vals = [
                (a, self.mock_bo._data[a])
                for a in self.mock_bo._data
                if a not in ("bo_name", "id", "last_updated")
                and a != "row_version"
                and self.mock_bo._data[a] != self.mock_bo._data.db_data.get(a)
            ]
            mock_dt = Mock(name="mock_dt")
            mock_dt.astimezone = Mock(return_value="mock_CURRENT_TIMESTAMP")
            mock_datetime.now = Mock(name="datetime.now", return_value=mock_dt)
            # Mock_DB_Val = Mock(
            #     name="Mock_DB_Val",
            #     side_effect=[v[1] for v in new_vals],
            # )
            self.mock_bo.fetch = AsyncMock(name="fetch")
            # Mock_DB_Eq = Mock(name="Mock_DB_Eq", return_value="mock eq")
            # self.mock_sql.get_sql_class = Mock(side_effect=[Mock_DB_Val, Mock_DB_Eq])
            id = self.mock_bo.id

            if exception:
                self.mock_sql.execute.side_effect = [Exception, None]
                with self.assertRaises(Exception):
                    await self.mock_bo.update_self(
                        transaction=self.mock_tx, session=session
                    )
            elif rowcount == 0:
                with self.assertRaises(RuntimeError):
                    await self.mock_bo.update_self(
                        transaction=self.mock_tx, session=session
                    )
            else:
                await self.mock_bo.update_self(
                    transaction=self.mock_tx, session=session
                )

            self.MockSQLTx.assert_not_called()
            self.MockSQL.assert_called_once_with(connection=self.mock_conn)
            self.mock_sql.update.assert_called_once_with(MOCK_TAB2)

            self.assertEqual(MockValue.call_args_list[0], call(id))
            self.assertEqual(
                MockValue.call_args_list[1],
                call("row_version", 2),
            )
            self.assertEqual(
                MockColumnName.call_args_list,
                [call("id"), call("row_version")],
            )
            self.assertEqual(
                MockEq.call_args_list,
                [
                    call("mock_column_name", "mock_value"),
                    call("mock_column_name", "mock_value"),
                ],
            )
            MockAnd.assert_called_once_with([MockEq(), MockEq()])

            self.mock_sql.where.assert_called_once_with(MockAnd())
            self.mock_bo.attribute_descriptions.assert_called_once_with()
            self.assertEqual(
                PersistentBusinessObject.convert_from_db.await_count,  # type: ignore
                len(convert_args),
                "attributes converted",
            )
            self.assertEqual(
                PersistentBusinessObject.convert_from_db.await_args_list, convert_args  # type: ignore
            )
            self.assertEqual(self.mock_sql.assignment.call_count, len(new_vals) + 2)
            self.assertEqual(MockValue.call_count, len(new_vals) + 4)
            for v in new_vals:
                MockValue.assert_any_call(v[0], v[1])
                self.mock_sql.assignment.assert_any_call(v[0], MockValue())
            MockValue.assert_any_call("row_version", 3)
            mock_datetime.now.assert_called_once_with()
            mock_dt.astimezone.assert_called_once_with(datetime.UTC)
            self.mock_sql.execute.assert_awaited_once_with()
            if exception:
                mock_rowcount.assert_not_awaited()
            else:
                mock_rowcount.assert_awaited_once_with()
            self.mock_bo.fetch.assert_awaited_once_with(
                transaction=self.mock_tx, id=id, session=session
            )

    async def test_205a_update_self_no_id(self):
        with self.assertRaises(AssertionError) as exp:
            await self.mock_bo.update_self(transaction=self.mock_tx)

    async def test_205b_update_self(self):
        self.mock_bo = MockPersistentBO2(bo_id=55)
        await self._205_update_self()

    async def test_205c_update_self(self):
        self.mock_bo = MockPersistentBO2(bo_id=55, mock_attr2=MockPersistentBO1())
        await self._205_update_self()

    async def test_205d_update_self(self):
        self.mock_bo = MockPersistentBO2(
            bo_id=55, mock_attr2=MockPersistentBO1(), mock_attr3=[1, 2, 3]
        )
        await self._205_update_self()

    async def test_205e_update_self_exception(self):
        self.mock_bo = MockPersistentBO2(bo_id=55)
        self.mock_bo.mock_attr1 = "changed value"
        await self._205_update_self(exception=True)

    async def test_205f_update_last_updated(self):
        self.mock_bo = MockPersistentBO2(bo_id=55)
        self.mock_bo.last_updated = datetime.datetime(2031, 4, 25, 13, 45)
        await self._205_update_self()

    async def test_205g_update_self_rejects_stale_version(self):
        self.mock_bo = MockPersistentBO2(bo_id=55)
        await self._205_update_self(rowcount=0)

    async def test_206_update_self_no_changed_values(self):
        """
        Test that when update_self is called with NO changed values,
        no UPDATE SQL is executed.
        """
        self.mock_bo = MockPersistentBO2(bo_id=55)
        self.mock_bo.row_version = 2
        # Set the _db_data to match current _data so there are no changes
        self.mock_bo._data._db_data = dict(self.mock_bo._data._data)

        # Use a function-based side_effect to handle the conversion properly
        async def mock_convert_from_db_func(
            value, data_type, constraint_values, db_conn=None
        ):
            # Just return the value as-is since we set up _db_data to match _data
            return value

        mock_convert_from_db = AsyncMock(
            name="convert_from_db",
            side_effect=mock_convert_from_db_func,
        )
        session = Mock(name="session")

        with (
            patch("business_objects.persistent_business_object.SQL", new=self.MockSQL),
            patch(
                "business_objects.persistent_business_object.SQLTransaction",
                new=self.MockSQLTx,
            ),
            patch(
                "business_objects.persistent_business_object.PersistentBusinessObject.convert_from_db",
                new=mock_convert_from_db,
            ),
        ):
            self.mock_bo.attribute_descriptions = Mock(
                name="attribute_descriptions", return_value=mock_attr_desc
            )
            self.mock_bo.fetch = AsyncMock(name="fetch")
            await self.mock_bo.update_self(transaction=self.mock_tx, session=session)

            self.MockSQLTx.assert_not_called()
            self.MockSQL.assert_called_once_with(connection=self.mock_conn)
            self.mock_sql.update.assert_called_once_with(MOCK_TAB2)
            self.mock_sql.where.assert_called_once()

            # No assignment calls should be made when there are no changes
            self.mock_sql.assignment.assert_not_called()
            # No execute should be called when there are no changes
            self.mock_sql.execute.assert_not_awaited()
            # fetch should still be called to refresh from DB
            self.mock_bo.fetch.assert_awaited_once_with(
                transaction=self.mock_tx, id=self.mock_bo.id, session=session
            )


class Test_300_BOBase_instancemethods(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.mock_bo = MockPersistentBO2()

    async def test_01_convert_from_db_none(self):
        self.assertIsNone(await self.mock_bo.convert_from_db(None, int, {}))

    async def test_01_convert_from_db_date_time(self):
        mock_tz_cet = datetime.timezone(datetime.timedelta(hours=+1), name="CET")
        mock_tz_est = datetime.timezone(datetime.timedelta(hours=-5), name="EST")
        mock_dt_utc = datetime.datetime(2031, 4, 25, 13, 45, tzinfo=datetime.UTC)
        mock_dt_cet = mock_dt_utc.astimezone(mock_tz_cet)
        mock_dt_est = mock_dt_utc.astimezone(mock_tz_est)
        mock_dt_none = datetime.datetime(2031, 4, 25, 13, 45)
        mock_date = datetime.date(2031, 4, 25)

        # convert 'CET' datetime string
        res = await self.mock_bo.convert_from_db(
            value=mock_dt_cet.isoformat(), typ=datetime.datetime, subtyp={}
        )
        self.assertEqual(mock_dt_cet, res)
        self.assertEqual(datetime.UTC, res.tzinfo)

        # convert 'CET' datetime object
        res = await self.mock_bo.convert_from_db(
            value=mock_dt_cet, typ=datetime.datetime, subtyp={}
        )
        self.assertEqual(mock_dt_cet, res)
        self.assertEqual(datetime.UTC, res.tzinfo)

        # convert 'EST' datetime string
        res = await self.mock_bo.convert_from_db(
            value=mock_dt_est.isoformat(), typ=datetime.datetime, subtyp={}
        )
        self.assertEqual(mock_dt_est, res)
        self.assertEqual(datetime.UTC, res.tzinfo)

        # convert 'UTC' datetime string
        res = await self.mock_bo.convert_from_db(
            value=mock_dt_utc.isoformat(), typ=datetime.datetime, subtyp={}
        )
        self.assertEqual(mock_dt_utc, res)
        self.assertEqual(datetime.UTC, res.tzinfo)

        # convert naive datetime string (assume UTC)
        res = await self.mock_bo.convert_from_db(
            value=mock_dt_none.isoformat(), typ=datetime.datetime, subtyp={}
        )
        self.assertEqual(mock_dt_none.replace(tzinfo=datetime.UTC), res)
        self.assertEqual(datetime.UTC, res.tzinfo)

        # convert naive datetime (assume UTC)
        res = await self.mock_bo.convert_from_db(
            value=mock_dt_none, typ=datetime.datetime, subtyp={}
        )
        self.assertEqual(mock_dt_none.replace(tzinfo=datetime.UTC), res)
        self.assertEqual(datetime.UTC, res.tzinfo)

        res = await self.mock_bo.convert_from_db(
            value=mock_date.isoformat(), typ=datetime.date, subtyp={}
        )
        self.assertEqual(mock_date, res)


class Test_400_Specializing(unittest.IsolatedAsyncioTestCase):
    """Tests for the Specializing mixin and related PersistentBusinessObject behaviour."""

    # ------------------------------------------------------------------ #
    #  Fixture classes – defined locally so each test run is deterministic #
    # ------------------------------------------------------------------ #

    def setUp(self):
        """Create a fresh set of mock BO classes for every test."""

        class GenericBO(PersistentBusinessObject):
            generic_attr = BOStr()

        class SpecializingBO(Specializing, GenericBO):
            special_attr = BOStr()

        class VerySpecializingBO(SpecializingBO):
            very_special_attr = BOStr()

        self.GenericBO = GenericBO
        self.SpecializingBO = SpecializingBO
        self.VerySpecializingBO = VerySpecializingBO

    # ------------------------------------------------------------------ #
    #  is_specializing                                                     #
    # ------------------------------------------------------------------ #

    def test_401_is_specializing_false_for_regular_bo(self):
        self.assertFalse(self.GenericBO.is_specializing())

    def test_401_is_specializing_true_for_specialized_mixin(self):
        self.assertTrue(self.SpecializingBO.is_specializing())

    def test_401_is_specializing_true_for_subclass_of_specialized(self):
        """A class that inherits from a Specializing BO (without re-applying the mixin)
        is also considered specializing."""
        self.assertTrue(self.VerySpecializingBO.is_specializing())

    def test_401_is_specializing_false_for_pbo_base(self):
        """PersistentBusinessObject itself is not a specialization."""
        self.assertFalse(PersistentBusinessObject.is_specializing())

    # ------------------------------------------------------------------ #
    #  register_bo_class – specialist registration                         #
    # ------------------------------------------------------------------ #

    def test_402_register_bo_class_populates_specialists_on_generic(self):
        """Registering a Specializing BO must add it to the base BO's specialists set."""
        self.SpecializingBO.register_bo_class()
        self.assertIn(self.SpecializingBO, self.GenericBO.specialists)

    def test_402_register_bo_class_also_adds_self_to_own_specialists(self):
        """After registration the specializing class must appear in its own specialists set."""
        self.SpecializingBO.register_bo_class()
        self.assertIn(self.SpecializingBO, self.SpecializingBO.specialists)

    def test_402_register_bo_class_multi_level(self):
        """Registering VerySpecializingBO must propagate to both SpecializingBO and GenericBO."""
        self.SpecializingBO.register_bo_class()
        self.VerySpecializingBO.register_bo_class()
        self.assertIn(self.VerySpecializingBO, self.GenericBO.specialists)
        self.assertIn(self.VerySpecializingBO, self.SpecializingBO.specialists)

    def test_402_register_bo_class_non_specializing_unaffected(self):
        """Registering a plain BO must not alter its (empty) specialists set."""
        self.GenericBO.register_bo_class()
        self.assertEqual(self.GenericBO.specialists, set())

    # ------------------------------------------------------------------ #
    #  attribute_descriptions with include_specialized                     #
    # ------------------------------------------------------------------ #

    def test_403_attribute_descriptions_without_include_specialized(self):
        """Without include_specialized the base BO returns only its own attributes."""
        self.SpecializingBO.register_bo_class()
        names = [
            d.name
            for d in self.GenericBO.attribute_descriptions(include_specialized=False)
        ]
        self.assertIn("generic_attr", names)
        self.assertNotIn("special_attr", names)

    def test_403_attribute_descriptions_with_include_specialized(self):
        """With include_specialized=True the base BO also returns attributes of specialist BOs."""
        self.SpecializingBO.register_bo_class()
        names = [
            d.name
            for d in self.GenericBO.attribute_descriptions(include_specialized=True)
        ]
        self.assertIn("generic_attr", names)
        self.assertIn("special_attr", names)

    def test_403_attribute_descriptions_no_duplicates(self):
        """Attributes already present on the base BO must not be duplicated even if a
        specialist declares the same attribute name."""
        self.SpecializingBO.register_bo_class()
        names = [
            d.name
            for d in self.GenericBO.attribute_descriptions(include_specialized=True)
        ]
        self.assertEqual(len(names), len(set(names)))

    # ------------------------------------------------------------------ #
    #  sql_create_table – skip for Specializing                             #
    # ------------------------------------------------------------------ #

    async def test_404_sql_create_table_skipped_for_specialized(self):
        """sql_create_table must be a no-op for a Specializing BO (it shares the base table)."""
        MockSQLTx = Mock(name="MockSQLTx")
        with patch(
            "business_objects.persistent_business_object.SQLTransaction",
            new=MockSQLTx,
        ):
            await self.SpecializingBO.sql_create_table()
        MockSQLTx.assert_not_called()

    async def test_404_sql_create_table_executes_for_generic(self):
        """sql_create_table must proceed normally for a non-Specializing base BO."""
        mock_sql = Mock(name="mock_sql")
        mock_sql.create_table = Mock(return_value=mock_sql)
        mock_sql.column = Mock()
        mock_sql.execute = AsyncMock()
        mock_tx = AsyncMock(name="mock_tx")
        mock_tx.__aenter__ = AsyncMock(return_value=mock_tx)
        mock_tx.__aexit__ = AsyncMock(return_value=False)
        mock_tx.sql = Mock(return_value=mock_sql)
        MockSQLTx = Mock(name="MockSQLTx", return_value=mock_tx)
        with patch(
            "business_objects.persistent_business_object.SQLTransaction",
            new=MockSQLTx,
        ):
            await self.GenericBO.sql_create_table()
        MockSQLTx.assert_called_once_with()
        mock_sql.create_table.assert_called_once_with(self.GenericBO.table)

    # ------------------------------------------------------------------ #
    #  _filter_conditions with specialists                                 #
    # ------------------------------------------------------------------ #

    def test_405_filter_conditions_no_specialists(self):
        """Without specialists _filter_conditions returns the given conditions unchanged."""
        mock_cond = Mock(name="mock_condition")
        with patch(
            "business_objects.persistent_business_object.MixinBase.specialist_conditions",
            return_value=[],
        ):
            result = self.GenericBO._filter_conditions(mock_cond)
        self.assertIs(result, mock_cond)

    def test_405_filter_conditions_no_specialists_none(self):
        """Without specialists and no conditions _filter_conditions returns None."""
        with patch(
            "business_objects.persistent_business_object.MixinBase.specialist_conditions",
            return_value=[],
        ):
            result = self.GenericBO._filter_conditions(None)
        self.assertIsNone(result)

    def test_405_filter_conditions_with_specialists_no_extra_cond(self):
        """With specialists _filter_conditions wraps a bo_name IN expression."""
        self.SpecializingBO.register_bo_class()
        mock_special_cond = Mock(name="mock_special_cond")
        with patch(
            "business_objects.persistent_business_object.MixinBase.specialist_conditions",
            return_value=[mock_special_cond],
        ) as mock_specialist_conditions:
            result = self.GenericBO._filter_conditions(None)
        mock_specialist_conditions.assert_called_once_with(self.GenericBO, None)
        self.assertIs(result, mock_special_cond)

    def test_405_filter_conditions_with_specialists_and_extra_cond(self):
        """With specialists and extra conditions _filter_conditions combines both with And."""
        self.SpecializingBO.register_bo_class()
        mock_cond = Mock(name="mock_condition")
        mock_special_cond = Mock(name="mock_special_cond")
        with (
            patch(
                "business_objects.persistent_business_object.MixinBase.specialist_conditions",
                return_value=[mock_special_cond],
            ) as mock_specialist_conditions,
            patch("business_objects.persistent_business_object.And") as MockAnd,
        ):
            result = self.GenericBO._filter_conditions(mock_cond)
        mock_specialist_conditions.assert_called_once_with(self.GenericBO, None)
        MockAnd.assert_called_once_with([mock_cond, mock_special_cond])
        self.assertIs(result, MockAnd())

    # ------------------------------------------------------------------ #
    #  get_matching_objects – bo_name column added when specialists exist  #
    # ------------------------------------------------------------------ #

    async def test_406_get_matching_objects_adds_bo_name_for_specialists(self):
        """When attributes are requested and specialists exist, 'bo_name' must be
        appended to the SELECT column list automatically."""
        self.SpecializingBO.register_bo_class()
        mock_cursor = Mock(name="mock_cursor")
        mock_cursor.fetchall = AsyncMock(return_value=[])
        mock_sql = Mock(name="mock_sql")
        mock_sql.execute = AsyncMock(return_value=mock_cursor)
        mock_sql.select = Mock(return_value=mock_sql)
        mock_sql.from_ = Mock(return_value=mock_sql)
        mock_sql.where = Mock(return_value=mock_sql)
        mock_sql.__aenter__ = AsyncMock(return_value=mock_sql)
        mock_sql.__aexit__ = AsyncMock(return_value=None)
        MockSQL = Mock(name="MockSQL", return_value=mock_sql)
        with (
            patch("business_objects.persistent_business_object.SQL", new=MockSQL),
            patch(
                "business_objects.persistent_business_object.MixinBase.specialist_conditions",
                return_value=[],
            ),
        ):
            await self.GenericBO.get_matching_objects(
                conditions=None, attributes=["generic_attr"]
            )
        select_call_args = mock_sql.select.call_args[0][0]
        self.assertIn("bo_name", select_call_args)
