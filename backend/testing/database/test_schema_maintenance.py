import unittest
from unittest.mock import AsyncMock, Mock, call, patch

from database.schema_maintenance import upgrade_db_schema


class Table:
    def __init__(self, table, specializing=False):
        self.table = table
        self.specializing = specializing

    def is_specializing(self):
        return self.specializing


class TestSchemaMaintenance(unittest.IsolatedAsyncioTestCase):
    async def test_version_one_adds_row_version_to_each_table_once(self):
        sql = Mock()
        sql.script.return_value = sql
        sql.execute = AsyncMock()
        transaction = Mock()
        transaction.__aenter__ = AsyncMock(return_value=transaction)
        transaction.__aexit__ = AsyncMock(return_value=False)
        transaction.sql.return_value = sql

        with patch(
            "database.schema_maintenance.SQLTransaction",
            return_value=transaction,
        ) as transaction_class:
            await upgrade_db_schema(
                1,
                2,
                [
                    Table("z_table"),
                    Table("a_table"),
                    Table("z_table"),
                    Table("specialized_table", specializing=True),
                ],
            )

        transaction_class.assert_called_once_with()
        self.assertEqual(
            sql.script.call_args_list,
            [
                call(
                    "ALTER TABLE a_table "
                    "ADD COLUMN row_version INTEGER NOT NULL DEFAULT 1"
                ),
                call(
                    "ALTER TABLE z_table "
                    "ADD COLUMN row_version INTEGER NOT NULL DEFAULT 1"
                ),
            ],
        )
        self.assertEqual(sql.execute.await_count, 2)
