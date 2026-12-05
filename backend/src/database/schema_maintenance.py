"""Manage DB schema versions and check compatibility"""

from graphlib import TopologicalSorter

from core.app_logging import getLogger, log_exit, VERBOSE_DEBUG, pprint_lines

LOG = getLogger(__name__)

import core.app
from core.exceptions import DBSchemaError, DataError, OperationalError
from business_objects.persistent_business_object import PersistentBusinessObject
import database
import database.dbms.db_base
from database.sql import SQL, SQLTransaction
from database.sql_statement import SQLTemplate
from bom_persistent.management.db_schema import DBSchema

CURRENT_DB_SCHEMA_VERSION = 2
COMPATIBLE_DB_SCHEMA_VERSIONS = [2]


async def _create_all_tables(
    objects: list[type[PersistentBusinessObject]],
):
    dependency_graph = {
        b: [
            r
            for r in (b.references() + list(getattr(b, "specialists", [])))
            if r is not b
        ]
        for b in objects
        if isinstance(b, type) and issubclass(b, PersistentBusinessObject)
    }
    LOG.log(
        VERBOSE_DEBUG,
        f"Dependency graph for persistent business objects: {[f'{b.__name__}: {[r.__name__ for r in dependency_graph[b]]}' for b in dependency_graph]}",
    )
    sorted_objects = list(TopologicalSorter(dependency_graph).static_order())
    LOG.log(
        VERBOSE_DEBUG,
        f"Sorted persistent business objects: {[c.__name__ for c in sorted_objects]}",
    )
    for bo in sorted_objects:
        if not (isinstance(bo, type) and issubclass(bo, PersistentBusinessObject)):
            raise TypeError(
                f"Business object {bo} is not a subclass of PersistentBusinessObject, cannot create table"
            )
        LOG.info(f"creating table '{bo.table}' for business class '{bo.__name__}'")
        await bo.sql_create_table()


async def upgrade_db_schema(
    from_version: int,
    to_version: int,
    objects: list[type[PersistentBusinessObject]],
):
    "Apply changes to the DB schema"
    LOG.info(f"Upgrade DB schema from version {from_version} to {to_version}")
    if from_version is None:
        await _create_all_tables(objects)
        return
    if from_version < 2:
        tables = {
            bo.table
            for bo in objects
            if not bo.is_specializing()
            and not (
                (skip := getattr(bo, "skip_create_table", None))
                and skip()  # pylint: disable=not-callable
            )
        }
        async with SQLTransaction() as transaction:
            for table in sorted(tables):
                await transaction.sql().script(
                    f"ALTER TABLE {table} "
                    "ADD COLUMN row_version INTEGER NOT NULL DEFAULT 1"
                ).execute()


async def check_db_schema():
    """check the version of the DB
    upgrade if necessary
    verify compatibility of the persistance tables
    """
    this_database = core.app.App.db
    if this_database.__class__ == database.dbms.db_base.DB:
        raise TypeError("cannot check abstract DB")
    LOG.debug("checking DB Schema")
    async with SQL() as sql:
        cur = await sql.script(SQLTemplate.TABLELIST).execute()
        table_count = await cur.rowcount
        # if table_count < 1:
        #     raise DBSchemaError("No tables in DB")
        LOG.debug(f"Found {table_count} tables in DB")
        if table_count > 0:
            if LOG.isEnabledFor(VERBOSE_DEBUG):
                for line in pprint_lines(
                    [row["table_name"] for row in await cur.fetchall()]
                ):
                    LOG.log(VERBOSE_DEBUG, line)

            try:
                db_schema = await DBSchema().fetch(newest=True)
                LOG.log(
                    VERBOSE_DEBUG,
                    f"DB schema version {db_schema.version_nr} found in DB",
                )
                if db_schema.version_nr is None:
                    LOG.error(
                        "No DB schema version found in DB. "
                        "Save data and remove tables from DB to rebuild schema."
                    )
                    raise DataError()
            except DataError as exc:
                raise DataError("Inconsistent DB") from exc
            except OperationalError:
                db_schema = DBSchema()
            except Exception as exc:  # pylint: disable=broad-exception-caught
                LOG.error(
                    f"An error occurred fetching DB schema version in check_db_schema(): {exc}"
                )
                db_schema = DBSchema()
        else:
            db_schema = DBSchema()
    # pylint: disable=no-member
    all_business_objects: list[type[PersistentBusinessObject]] = [
        pbo
        for pbo in PersistentBusinessObject.all_business_objects.values()
        if isinstance(pbo, type) and issubclass(pbo, PersistentBusinessObject)
    ]
    LOG.debug(f"Found {len(all_business_objects)} persistent business objects")
    if LOG.isEnabledFor(VERBOSE_DEBUG):
        for line in pprint_lines([bo.__name__ for bo in all_business_objects]):
            LOG.log(VERBOSE_DEBUG, line)
    if (
        db_schema.version_nr is None
        or db_schema.version_nr < CURRENT_DB_SCHEMA_VERSION
        or db_schema.version_nr not in COMPATIBLE_DB_SCHEMA_VERSIONS
    ):
        await upgrade_db_schema(
            db_schema.version_nr, CURRENT_DB_SCHEMA_VERSION, all_business_objects
        )
        upgraded = True
    else:
        upgraded = False

    ok = True
    for bo in all_business_objects:
        if not bo.is_specializing():
            LOG.debug(f"checking table for business object {bo.__name__}")
            ok = await this_database.check_table(bo) and ok
    if not ok:
        raise DBSchemaError("DB schema not compatible")
    if upgraded:
        await DBSchema(version_nr=CURRENT_DB_SCHEMA_VERSION).store()


log_exit(LOG)
