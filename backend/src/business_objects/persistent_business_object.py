"""Base class for persistent Business Objects

Persistent Business Objects are stored in the database and represent the
application's data model."""

import copy
import json
from inspect import iscoroutinefunction
from contextlib import nullcontext
from typing import Any, Type, Self, Optional, cast
from datetime import date, datetime, UTC
from functools import partial

from core.app_logging import (
    getLogger,
    log_exit,
    DEBUG,
    VERBOSE_DEBUG,
    redact,
    pprint_lines,
)

LOG = getLogger(__name__)

from core.exceptions import CannotStoreEmptyBO
from core.base_objects import ConnectionBaseClass
from core.util import _classproperty
from database.sql import SQL, SQLTransaction
from database.sql_expression import ColumnName, SQLExpression, And, Eq, Filter, Value
from database.sql_statement import SQLSubquery, CreateTable, NamedValueListList
from business_objects.bo_descriptors import BOBaseBase, AttributeDescription
from business_objects.business_object_base import BOBase
from business_objects.bo_mixins.bo_mixin import MixinBase
from business_objects.business_attribute_base import BaseFlag
from server.ws_connection_base import SessionBase


class PersistentBusinessObject(BOBase):
    """Base class for persistent Business Objects.
    Every subclass will be registered in a table in the database."""

    is_root_bo: bool = False

    @classmethod
    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)
        cls.specialists: set[type[PersistentBusinessObject]] = set()

    @classmethod
    def is_specializing(cls: Type[Self]) -> bool:
        """Return True if this class is a specialization of another business object class."""
        # Check if a specializing mixin is present in the MRO above
        return bool(
            callable(b := getattr(super(), "is_specializing", None))
            and b()  # pylint: disable=not-callable
        )

    # pylint: disable=no-self-argument
    @_classproperty
    def table(
        cls: Type[Self],  # type: ignore[reportGeneralTypeIssues]
    ) -> str:
        "Name of the BO's DB table"
        if cls.is_specializing():
            for super_cls in cls.__mro__:  # pylint: disable=no-member
                if (
                    issubclass(super_cls, PersistentBusinessObject)
                    and not super_cls.is_specializing()
                ):
                    return super_cls.table
        return super().table

    @classmethod
    def register_bo_class(cls):
        "Register the Business Object."
        if cls.is_specializing():
            specs: set[type[PersistentBusinessObject]] = {cls}
            for super_cls in cls.__mro__:
                if hasattr(super_cls, "specialists") and issubclass(
                    super_cls, PersistentBusinessObject
                ):
                    specs.add(super_cls)
                    super_cls.specialists = super_cls.specialists | specs
                    if (
                        not hasattr(super_cls, "is_specializing")
                    ) or not super_cls.is_specializing():
                        break
        super().register_bo_class()

    @classmethod
    def attributes_as_dict(cls, include_specialized: bool = False) -> dict[str, type]:
        """dict of BO attribute types with attribute names as keys.
        If 'include_specialized' is True, also include the attributes of specialized BOs.
        """
        attrs = super().attributes_as_dict()
        if include_specialized:
            attrs = MixinBase.add_specialized_attributes_as_dict(cls, attrs)
        return attrs

    @classmethod
    def attribute_descriptions(
        cls, include_specialized: bool = False
    ) -> list[AttributeDescription]:
        """Return the list of attribute descriptions for this business object class.
        If 'include_specialized' is True, also include the attributes of specialized BOs.
        """
        descriptions = super().attribute_descriptions()
        if include_specialized:
            descriptions = MixinBase.specialized_attribute_descriptions(
                cls, descriptions
            )
        return descriptions

    @classmethod
    def navigation_header(
        cls, ref: AttributeDescription | str | None = None
    ) -> dict[str, str] | None:
        """Return a navigation header for this business object class.
        'ref' can be used to specify a reference name if this BO is referenced by another BO.
        Return None if this BO should not be included in the navigation."""
        ref_name = ref.name if isinstance(ref, AttributeDescription) else ref
        if ref_name:
            return {
                "name": f"{cls.__name__.lower()}.{ref_name}",
                "display_name": f"{cls.__name__} ({ref_name})",
            }
        return {"name": cls.__name__.lower(), "display_name": cls.__name__}

    # pylint: disable=no-self-argument
    @_classproperty
    def all_business_objects(
        cls: Type[Self],  # type: ignore[reportGeneralTypeIssues]
    ) -> dict[str, type[BOBase]]:
        "Set of registered Business Objects"
        return {
            _name: _cls
            for _name, _cls in BOBase.all_business_objects.items()  # pylint: disable=no-member
            if issubclass(_cls, PersistentBusinessObject)
        }

    async def convert_from_db(
        self, value, typ, subtyp, db_conn: Optional[ConnectionBaseClass] = None
    ):
        "convert a value of type 'typ' read from the DB"
        # if LOG.isEnabledFor(VERBOSE_DEBUG):
        #     LOG.log(VERBOSE_DEBUG, "PersistentBusinessObject.convert_from_db:")
        #     for line in pprint_lines(
        #         {
        #             "value": value,
        #             "type(value)": type(value),
        #             "typ": typ,
        #             "subtyp": subtyp,
        #         }
        #     ):
        #         LOG.log(VERBOSE_DEBUG, f"  {line}")
        if value is None:
            return None
        if typ == date and isinstance(value, str):
            return date.fromisoformat(value)
        if typ == datetime and isinstance(value, (str, datetime)):
            dt = value if isinstance(value, datetime) else datetime.fromisoformat(value)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=UTC)
            return dt.astimezone(UTC)
        if typ in [dict, list] and isinstance(value, str):
            try:
                return json.loads(value)
            except json.JSONDecodeError as exc:
                LOG.error(
                    f"PersistentBusinessObject.convert_from_db: JSONDecodeError: {exc}"
                )
        if typ == BOBaseBase and isinstance(value, int):
            relation = subtyp.get("relation") if isinstance(subtyp, dict) else None
            if isinstance(relation, type) and issubclass(relation, BOBase):
                if relation is type(self) and value == self.id:
                    LOG.log(
                        VERBOSE_DEBUG,
                        "self references itself, return self to avoid fetching from DB again",
                    )
                    return self
                objs = await relation.get_matching_objects(
                    {"id": value}, db_conn=db_conn
                )
                if len(objs) == 1:
                    return objs[0]
                LOG.error(
                    "PersistentBusinessObject.convert_from_db: "
                    f"Could not find a single object of type {relation} with id {value}. "
                    f"Found {len(objs)} objects."
                )
            LOG.error(
                f"PersistentBusinessObject.convert_from_db: Cannot convert {value} to class {relation}"
            )
        if (
            isinstance(typ, type)
            and issubclass(typ, BaseFlag)
            and isinstance(value, str)
        ):
            value = subtyp["flag_type"].flags(
                value
            )  # TODO: Probably also check if subtype is valid and has 'flag_type' key
        return copy.deepcopy(value)

    @classmethod
    async def sql_create_table(cls):
        "Create a DB table for this class"
        LOG.log(VERBOSE_DEBUG, f"   collect attributes for {cls.__name__}")
        descriptions = cls.attribute_descriptions(include_specialized=True)

        if (
            skip := getattr(cls, "skip_create_table", None)
        ) and skip():  # pylint: disable=not-callable
            LOG.debug(
                f"PersistentBusinessObject.sql_create_table(): {cls.__name__} has no specific table, skipping creation"
            )
            return
        LOG.debug(f"PersistentBusinessObject.sql_create_table(): {cls.table=}")
        async with SQLTransaction() as txaction:
            create_table: CreateTable = txaction.sql().create_table(cls.table)
            for description in descriptions:
                for line in pprint_lines(description):
                    LOG.log(VERBOSE_DEBUG, f"   - {line}")
                create_table.column(
                    name=description.name,
                    data_type=description.data_type,
                    constraint=description.constraint,
                    **description.constraint_values,
                )
            await create_table.execute()

    @classmethod
    def _filter_conditions(
        cls, conditions: Optional[SQLExpression] = None, user: Optional[BOBase] = None
    ) -> SQLExpression | None:
        cond_list: list[SQLExpression] = [conditions] if conditions else []
        cond_list += MixinBase.special_conditions(gen_cls=cls, user=user)
        conds = [c for c in cond_list if c is not None]
        if len(conds) == 1:
            return conds[0]
        if len(conds) > 1:
            return And(conds)
        return None

    @classmethod
    async def count_rows(
        cls,
        conditions: Optional[dict] = None,
        session: Optional[SessionBase] = None,
        db_conn: Optional[ConnectionBaseClass] = None,
    ) -> int:
        """Count the number of existing business objects in the DB table matching the conditions"""
        async with SQL(db_conn) as sql:
            select = sql.select(["count(*) as count"]).from_(cls.table)
            filter_conditions: SQLExpression | None = cls._filter_conditions(
                Filter(conditions) if conditions else None,
                user=session.user if session else None,
            )
            if filter_conditions:
                select.where(filter_conditions)
            result = await (await select.execute()).fetchone()
            LOG.debug(
                f"PersistentBusinessObject.count_rows({conditions=}) "
                f"{result=} -> return {result['count']}"
            )
        return result["count"]

    @classmethod
    async def get_matching_ids(
        cls,
        conditions: dict | None = None,
        session: Optional[SessionBase] = None,
        db_conn: Optional[ConnectionBaseClass] = None,
    ) -> list[int]:
        """Get the ids of business objects matching the conditions"""
        async with SQL(db_conn) as sql:
            select = sql.select(["id"]).from_(cls.table)
            filter_conditions: SQLExpression | None = cls._filter_conditions(
                Filter(conditions) if conditions else None,
                user=session.user if session else None,
            )
            if filter_conditions:
                select.where(filter_conditions)
            if LOG.isEnabledFor(VERBOSE_DEBUG):
                LOG.log(
                    VERBOSE_DEBUG,
                    f"PersistentBusinessObject.get_matching_ids: {cls.__name__} user={session.user if session else 'N/A'}",
                )
                for line in pprint_lines(select.get_sql()):
                    LOG.log(VERBOSE_DEBUG, f"   {line}")

            result = await (await select.execute()).fetchall()
        LOG.debug(
            f"PersistentBusinessObject.get_matching_ids(conditions={redact(conditions)}) -> {result=}"
        )
        return [id["id"] for id in result]

    @classmethod
    async def get_single_matching_id(
        cls,
        conditions: dict | None = None,
        session: Optional[SessionBase] = None,
        db_conn: Optional[ConnectionBaseClass] = None,
    ) -> int | None:
        """Get the id of a single business object matching the conditions. Raises ValueError if more than one id matches conditions."""
        ids = await cls.get_matching_ids(conditions, session=session, db_conn=db_conn)
        LOG.log(
            VERBOSE_DEBUG,
            f"PersistentBusinessObject.get_single_matching_id({conditions=}) -> {ids=}",
        )
        if len(ids) == 1:
            return ids[0]
        if len(ids) > 1:
            raise ValueError(
                f"PersistentBusinessObject.get_single_matching_id: "
                f"Multiple objects found for {cls.__name__} with conditions {conditions}"
            )
        return None

    @classmethod
    async def get_matching_objects(
        cls,
        conditions: dict | None = None,
        attributes: list[str] | None = None,
        session: Optional[SessionBase] = None,
        db_conn: Optional[ConnectionBaseClass] = None,
    ) -> list[BOBase]:
        """Get the business objects matching the conditions"""
        if attributes:
            cols = [
                a
                for a in attributes
                if a in cls.attributes_as_dict(include_specialized=True)
            ]
            if "id" not in cols:
                cols.append("id")
            if "row_version" not in cols:
                cols.append("row_version")
            if "bo_name" not in cols and getattr(cls, "specialists", None):
                cols.append("bo_name")
        else:
            cols = None
        async with SQL(db_conn) as sql:
            select = sql.select(cols).from_(cls.table)
            filter_conditions: SQLExpression | None = cls._filter_conditions(
                Filter(conditions) if conditions else None,
                user=session.user if session else None,
            )
            if filter_conditions:
                select.where(filter_conditions)
            if LOG.isEnabledFor(VERBOSE_DEBUG):
                LOG.log(
                    VERBOSE_DEBUG,
                    f"PersistentBusinessObject.get_matching_objects: {cls.__name__} user={session.user if session else 'N/A'}",
                )
                for line in pprint_lines(select.get_sql()):
                    LOG.log(VERBOSE_DEBUG, f"   {line}")
            result = await (await select.execute()).fetchall()
        LOG.debug(
            f"PersistentBusinessObject.get_matching_objects(conditions={redact(conditions)}, {attributes=}) "
            f"-> {len(result)} objects"
        )
        if LOG.isEnabledFor(VERBOSE_DEBUG):
            for line in pprint_lines(redact(result)):
                LOG.log(VERBOSE_DEBUG, f"  {line}")
        descriptions = {
            d.name: d for d in cls.attribute_descriptions(include_specialized=True)
        }
        objects: list[BOBase] = []
        for obj in result:
            target_cls: type[PersistentBusinessObject] = cls
            if "bo_name" in obj and obj["bo_name"] is not None:
                resolved_cls = cls.get_business_object_by_name(obj["bo_name"])
                if not issubclass(resolved_cls, PersistentBusinessObject):
                    raise TypeError(
                        f"Resolved class {resolved_cls.__name__} is not a PersistentBusinessObject"
                    )
                target_cls = cast(type[PersistentBusinessObject], resolved_cls)
            target_id = obj.get("id")
            LOG.debug(f"Creating {target_cls.__name__} object with id={target_id}")
            target_obj: Self | PersistentBusinessObject = target_cls(bo_id=target_id)
            for key, value in obj.items():
                if key == "id":
                    continue
                description = descriptions.get(key)
                if description is None:
                    setattr(target_obj, key, value)
                    continue
                setattr(
                    target_obj,
                    key,
                    await target_obj.convert_from_db(
                        value,
                        description.data_type,
                        description.constraint_values,
                        db_conn=db_conn,
                    ),
                )
            objects.append(target_obj)
        return objects

    async def fetch(
        self,
        id=None,
        newest: bool = False,
        session: Optional[SessionBase] = None,
        transaction: Optional[SQLTransaction] = None,
    ):
        """Fetch the content for a business object instance from the DB.
        If 'id' is given, fetch the identified object
        If 'id' omitted and 'newest'=True fetch the object with highest id
        If the oject is not found in the DB return the instance unchanged
        """
        LOG.log(VERBOSE_DEBUG, f"PersistentBusinessObject.fetch({id=}, {newest=})")
        if id is None:
            id = self.id
        # LOG.debug(f"fetching {self} with {id=}, {newest=}")
        mixin = getattr(self, "fetch_mixin", None)
        if mixin and not iscoroutinefunction(mixin):
            raise TypeError(
                f"PersistentBusinessObject.fetch: Expected coroutine function for fetch_mixin, got {type(mixin).__name__}"
            )
        if (
            id is None
            and not newest
            and (
                mixin is None
                or getattr(mixin, "__func__", None) is MixinBase.fetch_mixin
            )
        ):
            LOG.debug(f"fetching {self} without id or newest")
            return self
        async with (
            nullcontext(transaction) if transaction else SQLTransaction()
        ) as transaction:
            if transaction is None:
                raise ValueError("No transaction provided for fetch operation")
            if mixin:
                await mixin(
                    transaction=transaction, id=id, newest=newest, session=session
                )
            else:
                await self.fetch_self(
                    transaction=transaction, id=id, newest=newest, session=session
                )
        return self

    async def fetch_self(
        self,
        transaction: SQLTransaction,
        id=None,
        newest: bool = False,
        session: Optional[SessionBase] = None,
    ):
        LOG.log(
            VERBOSE_DEBUG,
            f"PersistentBusinessObject.fetch_self: {self.__class__.__name__} {self.id=}, {id=}, {newest=}, {session.user if session else 'N/A'}",
        )

        # Guards
        if self._data is None:
            raise RuntimeError(f"Cannot fetch {self} as it has no data")
        if id is not None and newest:
            raise ValueError(f"Cannot specify both 'id' ({id}) and 'newest' ({newest})")
        if id is not None and self.id is not None and id != self.id:
            raise ValueError(
                f"Specified 'id' ({id}) does not match the instance's id ({self.id})"
            )
        if id is None and not newest:
            raise ValueError("Either 'id' must be specified or 'newest' must be True")

            # Build conditions for the SQL query based on the provided id and newest flag
        db_connection = transaction.connection if transaction else None
        select = SQL(connection=db_connection).select([], True).from_(self.table)
        if id is not None:
            filter_conditions = self._filter_conditions(
                Eq("id", id), user=session.user if session else None
            )
            if filter_conditions:
                select.where(filter_conditions)
        else:
            subselect = SQL().select(["MAX(id) as max_id"]).from_(self.table)
            filter_conditions = self._filter_conditions(
                user=session.user if session else None,
            )
            if filter_conditions:
                subselect.where(filter_conditions)
            select.where(Eq("id", SQLSubquery(subselect)))

        if LOG.isEnabledFor(VERBOSE_DEBUG):
            LOG.log(VERBOSE_DEBUG, f"{self.__class__.__name__}.fetch_self: fetching")
            for line in pprint_lines(select.get_sql()):
                LOG.log(VERBOSE_DEBUG, f"   {line}")

        # Execute the SQL query and fetch the result
        db_data = await (await select.execute()).fetchone()

        # If newest is True, assign _data from cache if its already available
        if newest and db_data:
            raw_id = db_data.get("id")
            if isinstance(raw_id, int):
                data_object = self.__class__.get_data_object(raw_id)
                if data_object is not None:
                    self.set_data_object(data_object)

        # Read the fetched data and populate the business object's attributes
        if db_data:
            self._data.db_data = db_data
            if LOG.isEnabledFor(VERBOSE_DEBUG):
                LOG.log(
                    VERBOSE_DEBUG, f"{self.__class__.__name__}.fetch_self: _db_data="
                )
                for line in pprint_lines(self._data.db_data):
                    LOG.log(VERBOSE_DEBUG, f"  {line}")

            for description in self.attribute_descriptions():
                # LOG.log(
                #     DEBUG,
                #     f"Processing attribute {description.name}, will be converted from DB value {self._data.db_data.get(description.name)}",
                # )
                self._data[description.name] = await self.convert_from_db(
                    self._data.db_data.get(description.name),
                    description.data_type,
                    description.constraint_values,
                    db_conn=transaction.connection,
                )
                # LOG.log(
                #     VERBOSE_DEBUG,
                #     f"Converted attribute {description.name}",
                # )
            if LOG.isEnabledFor(VERBOSE_DEBUG):
                LOG.log(VERBOSE_DEBUG, f"{self.__class__.__name__}.fetch_self: _data=")
                for line in pprint_lines(self._data):
                    LOG.log(VERBOSE_DEBUG, f" -  {line}")
        # LOG.debug(f"Fetched {self} from DB: {self._data=}")

    async def store(
        self,
        session: Optional[SessionBase] = None,
        transaction: Optional[SQLTransaction] = None,
    ):
        """Store the business object in the database.
        If 'self.id is None' a new row is inserted
        Else the existing row is updated
        """
        old_values: dict[str, Any] = {}
        LOG.log(
            VERBOSE_DEBUG,
            f"{self.__class__.__name__}.store({session.user if session else 'N/A'})",
        )
        async with (
            nullcontext(transaction) if transaction else SQLTransaction()
        ) as transaction:
            if transaction is None:
                raise ValueError("No transaction provided for store operation")
            if (mixin := getattr(self, "store_mixin", None)) and iscoroutinefunction(
                mixin
            ):
                old_values = await mixin(
                    transaction=transaction, session=session
                )  # pylint: disable=not-callable
            elif self.id is None:
                await self.insert_self(transaction=transaction, session=session)
            else:
                old_values = await self.update_self(
                    transaction=transaction, session=session
                )
            transaction.add_after_commit(
                partial(self._notify_store, session, old_values=old_values),
                description="Notify after store",
            )
        # await self._notify_store(session, old_values=old_values)

    async def business_values_as_dict(
        self,
        session: Optional[SessionBase] = None,
        transaction: Optional[SQLTransaction] = None,
    ) -> dict[str, Any]:
        LOG.debug(
            f"{self}.business_values_as_dict: {self.id=}, user={getattr(session, 'user', None)}"
        )
        await self.fetch(self.id, session=session, transaction=transaction)
        business_values = await super().business_values_as_dict(session=session)
        if LOG.isEnabledFor(VERBOSE_DEBUG):
            LOG.log(
                VERBOSE_DEBUG,
                f"PersistentBusinessObject({self}).business_values_as_dict returning:",
            )
            for line in pprint_lines(business_values):
                LOG.log(VERBOSE_DEBUG, f"{  line}")
        return business_values

    async def insert_self(
        self, transaction: SQLTransaction, session: Optional[SessionBase] = None
    ):
        LOG.log(
            VERBOSE_DEBUG,
            f"{self.__class__.__name__}.insert_self: user={session.user if session else 'N/A'}",
        )
        LOG.log(VERBOSE_DEBUG, f"{self.__class__.__name__}.insert_self: {self._data=}")
        if self.id is not None:
            raise ValueError(f"id must be None for {self} insert operation")
        if self._data is None:
            raise CannotStoreEmptyBO(f"_data must be set for {self} insert operation")
        # snapshot taken before any modification so a rollback can restore it in place
        data_object = self._data
        saved_values = copy.deepcopy(data_object._data)
        saved_db_values = copy.deepcopy(data_object.db_data)

        def restore_data() -> None:
            data_object._data.clear()
            data_object._data.update(saved_values)
            data_object.db_data = saved_db_values

        transaction.add_after_rollback(
            restore_data, description="Restore ._data of inserted object"
        )
        self.bo_name = self.bo_type_name()
        values_to_store: NamedValueListList = [
            (k, v) for k, v in self._data.items() if k != "id" and v is not None
        ]
        if not values_to_store:
            raise CannotStoreEmptyBO(f"Cannot store {self._data=} as it has no values")
        # if LOG.isEnabledFor(VERBOSE_DEBUG):
        #     for k, v in self._data.items():
        #         if k != "id" and v is None:
        #             LOG.log(VERBOSE_DEBUG, f"{k=}: {v}")
        LOG.debug(
            f"Inserting new {self} into DB; user={session.user if session else 'N/A'}"
        )
        db_connection = transaction.connection if transaction else None
        insert = (
            SQL(connection=db_connection)
            .insert(self.table)
            .rows(values_to_store)
            .returning("id")
        )
        if LOG.isEnabledFor(VERBOSE_DEBUG):
            LOG.log(VERBOSE_DEBUG, f"{self.__class__.__name__}.insert_self: inserting")
            for line in pprint_lines(insert.get_sql()):
                LOG.log(VERBOSE_DEBUG, f"   {line}")
        cursor = await insert.execute()
        fetched_returning = await cursor.fetchone()
        id = fetched_returning.get("id")
        if id is None:
            raise RuntimeError(f"Failed to insert {self} into DB, no id returned")
        if self.__class__.get_data_object(id) is not None:
            raise RuntimeError(
                f"Failed to insert {self} into DB, id {id} already exists"
            )
        LOG.log(DEBUG, f"Inserted new {self} into DB returning id={id}")
        transaction.add_after_rollback(
            partial(self._assign_id, self.id, force_none=True),
            description="Restore id of inserted object to None",
        )
        self._assign_id(id)
        LOG.log(DEBUG, f"Assigned id {self.id} to {self}")

        # read the new row back to get any default values set by the DB
        await self.fetch(transaction=transaction, id=self.id, session=session)

    async def update_self(
        self, transaction: SQLTransaction, session: Optional[SessionBase] = None
    ) -> dict[str, Any]:
        assert self.id is not None, "id must not be None for update operation"
        if self._data is None:
            raise CannotStoreEmptyBO(f"Cannot update {self} as it has no data")
        expected_row_version = self.row_version
        if expected_row_version is None:
            raise RuntimeError(
                f"Cannot update {self} without a loaded row version"
            )
        if LOG.isEnabledFor(VERBOSE_DEBUG):
            LOG.log(
                VERBOSE_DEBUG,
                f"{self.__class__.__name__}._update_self: user={session.user if session else 'N/A'}, _data=",
            )
            for line in pprint_lines(self._data):
                LOG.log(VERBOSE_DEBUG, f" -  {line}")
        db_connection = transaction.connection if transaction else None
        update = (
            SQL(connection=db_connection)
            .update(self.table)
            .where(
                And(
                    [
                        Eq(ColumnName("id"), Value(self.id)),
                        Eq(
                            ColumnName("row_version"),
                            Value("row_version", expected_row_version),
                        ),
                    ]
                )
            )
        )
        previous_values = await self._convert_db_data_from_db(
            db_conn=transaction.connection
        )
        changed_values = self._detect_changes(previous_values)
        if changed_values:
            for k, v in changed_values.items():
                update.assignment(k, Value(k, v))
            update.assignment(
                "row_version",
                Value("row_version", expected_row_version + 1),
            )
            self._data["last_updated"] = datetime.now().astimezone(UTC)
            update.assignment(
                "last_updated", Value("last_updated", self._data["last_updated"])
            )
        try:
            if changed_values:
                if LOG.isEnabledFor(VERBOSE_DEBUG):
                    LOG.log(
                        VERBOSE_DEBUG,
                        f"{self.__class__.__name__}.update_self: updating",
                    )
                    for line in pprint_lines(update.get_sql()):
                        LOG.log(VERBOSE_DEBUG, f"   {line}")
                transaction.add_after_rollback(
                    partial(self.fetch, id=self.id, session=session),
                    description="Fetch row from DB after UPDATE rollback",
                )
                cursor = await update.execute()
                update_rowcount = await cursor.rowcount
                if update_rowcount != 1:
                    raise RuntimeError(
                        f"Update failed for {self}: {update_rowcount} rows affected"
                    )
        finally:
            # read the row back to get any changes made by the DB (e.g. triggers)
            await self.fetch(transaction=transaction, id=self.id, session=session)
        changes = self._detect_changes(old_values=previous_values)
        return {k: v for k, v in previous_values.items() if k in changes}

    async def _convert_db_data_from_db(
        self, db_conn: Optional[ConnectionBaseClass] = None
    ) -> dict[str, Any]:
        if self._data is None:
            raise RuntimeError(f"Cannot convert DB data for {self} as it has no data")
        descriptions = {d.name: d for d in self.attribute_descriptions()}
        converted: dict[str, Any] = {}
        for k, _ in self._data.items():
            if k not in ("bo_name", "id"):
                converted[k] = await self.convert_from_db(
                    self._data.db_data.get(k),
                    descriptions[k].data_type,
                    descriptions[k].constraint_values,
                    db_conn=db_conn,
                )
        return converted

    def _detect_changes(
        self, old_values: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        if self._data is None:
            return {}
        if old_values is None or old_values == {}:
            return {
                k: v
                for k, v in self._data.items()
                if k not in ("bo_name", "id", "row_version")
            }

        changes: dict[str, Any] = {}
        for k, old_value in old_values.items():
            if k not in ("bo_name", "id", "last_updated", "row_version"):
                if (
                    (  # pylint: disable=protected-access
                        old_value._data != self._data[k]._data
                    )
                    if isinstance(old_value, BOBase)
                    and isinstance(self._data[k], BOBase)
                    else old_value != self._data[k]
                ):
                    changes[k] = self._data[k]
        return changes


log_exit(LOG)
