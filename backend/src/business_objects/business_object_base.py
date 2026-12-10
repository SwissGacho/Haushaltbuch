"""Base module for Business Object logic

Business objects are classes that support persistance in the data base
"""

import asyncio
from datetime import datetime
import itertools
from typing import Any, Type, Optional, Self
import weakref
import copy

from core.app_logging import (
    getLogger,
    log_exit,
    VERBOSE_DEBUG,
    DEBUG,
    pprint_lines,
    callable_name,
)

LOG = getLogger(__name__)

from core.util import _classproperty
from core.base_objects import ConnectionBaseClass
from core.app import App
import core.exceptions
from core.exceptions import DataError
from business_objects.bo_data import BOData
from business_objects.bo_descriptors import (
    AttributeAccessLevel,
    AttributeDescription,
    AttributeType,
    BOColumnConstraint,
    BOBaseBase,
    BOCallback,
    _PersistentAttr,
    BOStr,
    BOId,
    BODatetime,
)
from business_objects.bo_semantic_role import BOSemanticRole
from server.ws_connection_base import SessionBase


class BOBase(BOBaseBase):
    "Business Object baseclass"

    bo_name = BOStr(access_level=AttributeAccessLevel.AAL_READ_ONLY)

    id = BOId(
        BOColumnConstraint.BOC_PK_INC, access_level=AttributeAccessLevel.AAL_READ_ONLY
    )
    last_updated = BODatetime(
        BOColumnConstraint.BOC_DEFAULT_CURR | BOColumnConstraint.BOC_ON_UPDATE_CURR,
        access_level=AttributeAccessLevel.AAL_READ_ONLY,
    )
    _table = None
    _attributes: dict[str, list[AttributeDescription]] = {}
    _business_objects: dict[str, type["BOBase"]] = {}

    _creation_subscribers: dict[int, BOCallback] = {}
    _change_subscribers: dict[int, BOCallback] = {}

    _last_subscriber_id = itertools.count(1)

    def __init_subclass__(cls) -> None:
        super().__init_subclass__()
        cls._data_objects: weakref.WeakValueDictionary[int, BOData] = (
            weakref.WeakValueDictionary()
        )
        cls._creation_subscribers = {}
        cls._change_subscribers = {}

    @classmethod
    def get_data_object(cls, bo_id: int | None) -> BOData | None:
        """Retrieve the data object for the given ID, if it exists."""
        if bo_id is None:
            return None
        return cls._data_objects.get(bo_id)

    # pylint: disable=redefined-builtin, unused-argument
    def __init__(
        self,
        *args,
        bo_id: int | None = None,
        session: Optional[SessionBase] = None,
        **attributes,
    ) -> None:
        if self.__class__ is BOBase:
            raise TypeError(
                "BOBase is an abstract class and cannot be instantiated directly"
            )
        if LOG.isEnabledFor(DEBUG):
            LOG.debug(f"{self.__class__.__name__}.__init__({bo_id=},{session=}")
            LOG.log(VERBOSE_DEBUG, "attributes:")
            for line in pprint_lines(attributes):
                LOG.log(VERBOSE_DEBUG, f"    {line}")
            LOG.log(
                VERBOSE_DEBUG,
                f" -  id={id(self)}",
            )

        # Initialize instance-specific attributes
        self._data: BOData | None = None

        # Assign data object based on bo_id
        data_object = self.__class__.get_data_object(bo_id)
        if data_object is None:
            data_object = BOData(self.__class__, bo_id)
        self.set_data_object(data_object)
        self._init_attrs(attributes)
        BOBase.subscriptions_report()
        # Construction does not change persisted state; store() emits change notifications.

    def _assign_id(self, value: int | None, force_none: bool = False) -> None:
        """Internal use only. Assign 'id' directly, bypassing the public setter's
        restriction."""
        LOG.log(
            VERBOSE_DEBUG,
            f"BOBase._assign_id: {self.__class__.__name__} assigning id={value}",
        )
        if self._data is None:
            raise RuntimeError("Business object has no data object set. ")
        if value is None and "id" in self._data and force_none:
            LOG.log(
                VERBOSE_DEBUG,
                f"BOBase._assign_id: {self.__class__.__name__}"
                f" forcefully setting id from {self._data['id']} to None",
            )
            self.remove_class_data_object(self._data["id"])
            self._data["id"] = None
            return
        if self.id is not None:
            raise RuntimeError(
                f"ID is already assigned as {self.id} and cannot be changed to {value}."
            )
        if "id" in [attr.name for attr in self.__class__.attribute_descriptions()]:
            self._data["id"] = value
            if self.id != value:
                raise RuntimeError(
                    f"id assignment failed, should be {value}, but is {self.id}"
                )
            self.__class__.add_class_data_object(self._data, self.id)
            return
        raise RuntimeError(
            f"Business object {self.__class__.__name__} has no 'id' attribute to assign value {value}"
        )

    def _init_attrs(self, attributes: dict[str, Any]):
        for attribute, value in attributes.items():
            setattr(self, attribute, value)

    def handle_callback_result(self, task: asyncio.Task):
        """Logs exceptions from background callback tasks."""
        try:
            task.result()  # Raise exception if one occurred during the task
        except core.exceptions.WSConnectionClosed as e:
            # Client disconnected before the notification could be sent; harmless.
            LOG.debug(
                f"Connection closed while running background callback task {task.get_name()}: {e}"
            )
        except Exception:  # pylint: disable=broad-exception-caught
            LOG.exception(
                f"Exception raised in background creation callback task: {task.get_name()}"
            )

    def __repr__(self) -> str:
        return (
            f"{self.__class__.__name__} "
            f"({', '.join([a+': '+str(v) for a,v in self._data.items() if v is not None]) if self._data is not None else ''})"
        )

    def __str__(self) -> str:
        return (
            f"{self.__class__.__name__}({self.id})"
            if self.id
            else f"{self.__class__.__name__}(no id)"
        )

    def __eq__(self, value: object) -> bool:
        return type(value) is type(self) and self._data is value._data

    def __hash__(self) -> int:
        return hash(self._data)

    def get_data[T](self, bo_descriptor: _PersistentAttr[T]) -> T | None:
        """Get the data of a business object attribute.
        This method is used to access the data of a business object attribute
        in a type-safe way, using the attribute descriptor.
        """
        if not bo_descriptor.my_name:
            raise ValueError(
                f"Attribute descriptor {bo_descriptor} has no name assigned"
            )
        if self._data is None:
            raise RuntimeError("Business object has no data object set. ")
        return self._data[bo_descriptor.my_name]

    def set_data[T](self, bo_descriptor: _PersistentAttr[T], value: T | None):
        """Set the data of a business object attribute.
        This method is used to set the data of a business object attribute
        in a type-safe way, using the attribute descriptor.
        """
        if not bo_descriptor.my_name:
            raise ValueError(
                f"Attribute descriptor {bo_descriptor} has no name assigned"
            )
        if self._data is None:
            raise RuntimeError("Business object has no data object set. ")
        self._data[bo_descriptor.my_name] = value

    def json_encode(self) -> dict | None:
        "Return a JSON-serializable representation of the business object"
        return {
            "bo_type": self._name(),
            "id": self.id,
            "display_name": self.display_name,
        }

    @classmethod
    def navigation_header(
        cls, ref: AttributeDescription | str | None = None
    ) -> dict[str, str] | None:
        """Return a navigation header for this business object class.
        'ref' can be used to specify a reference name if this BO is referenced by another BO.
        Return None if this BO should not be included in the navigation."""
        return None

    @classmethod
    def display_name_components(cls) -> list[str]:
        """Return a list of attribute names that should be used to construct the display name."""
        return [
            cur.name
            for cur in cls.attribute_descriptions(include_specialized=True)
            if cur.constraint_values.get("semantic_role") == BOSemanticRole.BONAME
        ]

    @property
    def display_name(self) -> str:
        """A human-readable name for this business object instance, used in the frontend."""
        bo_names = [
            str(getattr(self, attr))
            for attr in self.__class__.display_name_components()
            if getattr(self, attr) is not None
        ]
        return ", ".join(bo_names) if bo_names else str(self)

    def set_data_object(self, data_object: BOData):
        """Set the data object for this instance. Used when loading from the database."""
        if self.data_object_set:
            raise DataError("Data object is already set for this instance")
        self._data = data_object
        data_object.wrappers.add(self)
        if self.id is not None:
            self.__class__.add_class_data_object(data_object, self.id)

    @classmethod
    def add_class_data_object(cls, data_object: BOData, id: int):
        """Add a data object for this class. Used when loading from the database."""
        existing = cls.get_data_object(id)
        if existing is not None:
            if existing is not data_object:
                raise DataError(
                    f"Tried to overwrite existing data object for {cls.__name__} with id {id}"
                )
            # If the existing data object is the same as the one being added, do nothing
            return

        LOG.log(
            VERBOSE_DEBUG, f"Adding class data object for {cls.__name__} with id {id}"
        )
        cls._data_objects[id] = data_object
        cls.subscriptions_report()

    @classmethod
    def remove_class_data_object(cls, id: int):
        """Remove a data object for this class. Used when unloading from the database."""
        if id in cls._data_objects:
            LOG.log(
                VERBOSE_DEBUG,
                f"Removing class data object for {cls.__name__} with id {id}",
            )
            del cls._data_objects[id]
            cls.subscriptions_report()

    @property
    def data_object_set(self) -> bool:
        """Return True if this instance has a data object set, False otherwise."""
        return self._data is not None

    @classmethod
    def add_attribute(
        cls,
        attribute_name: str,
        data_type: type,
        constraint_flag: BOColumnConstraint,
        attribute_type: AttributeType,
        access_level: AttributeAccessLevel = AttributeAccessLevel.AAL_READ_WRITE,
        **flag_values,
    ):
        if not cls._attributes.get(cls.__name__):
            cls._attributes[cls.__name__] = []
        if any(a.name == attribute_name for a in cls._attributes[cls.__name__]):
            LOG.warning(
                f"BOBase.add_attribute({cls.__name__}, {attribute_name}) already registered"
            )
            return
        LOG.log(VERBOSE_DEBUG, f"Adding attribute {attribute_name} to {cls.__name__}")
        cls._attributes[cls.__name__].append(
            AttributeDescription(
                name=attribute_name,
                data_type=data_type,
                constraint=constraint_flag,
                constraint_values=flag_values,
                access_level=access_level,
                attribute_type=attribute_type,
            )
        )

    @classmethod
    def register_bo_class(cls):
        "Register the Business Object."
        BOBase._business_objects |= {cls._name(): cls}
        LOG.debug(f"""registered {'specialized ' 
                            if callable(is_spec:=getattr(cls, 'is_specializing', False)) and is_spec() else '' # pylint: disable=not-callable
                            }class '{cls.__name__}' as {cls._name()}""")

    # pylint: disable=no-self-argument
    @_classproperty
    def all_business_objects(
        cls: Type[Self],  # type: ignore[reportGeneralTypeIssues]
    ) -> dict[str, type["BOBase"]]:
        "Set of registered Business Objects"
        return cls._business_objects

    @classmethod
    def get_business_object_by_name(cls, name: str) -> type["BOBase"]:
        "Get a business object class by its name"
        if name in cls._business_objects:
            return cls._business_objects[name]
        raise ValueError(f"No type of business object with name '{name}' found")

    @classmethod
    def _name(cls) -> str:
        "Normalized name of the business object class"
        return cls.__name__.lower()

    # pylint: disable=no-self-argument
    @_classproperty
    def table(
        cls: Type[Self],  # type: ignore[reportGeneralTypeIssues]
    ) -> str:
        "Name of the BO's DB table"
        return cls._table or cls._name() + "s"

    @classmethod
    def attributes_as_dict(cls) -> dict[str, type]:
        "dict of BO attribute types with attribute names as keys"
        cls_cols = {a.name: a.data_type for a in cls._attributes.get(cls.__name__, [])}
        assert cls.__base__ is not None, "BOBase.__base__ is None"
        for base in cls.__bases__:
            if issubclass(base, BOBase):
                cls_cols = base.attributes_as_dict() | cls_cols
        return cls_cols

    @classmethod
    def business_attributes_as_dict(cls) -> dict[str, type]:
        "dict of BO attribute types with attribute names as keys"
        cls_cols = {
            a.name: a.data_type
            for a in cls._attributes.get(cls.__name__, [])
            if a.access_level != AttributeAccessLevel.AAL_WRITE_ONLY
        }
        assert cls.__base__ is not None, "BOBase.__base__ is None"
        for base in cls.__bases__:
            if issubclass(base, BOBase):
                cls_cols = base.business_attributes_as_dict() | cls_cols
        return cls_cols

    @classmethod
    def attribute_descriptions(
        cls, include_specialized: bool = False
    ) -> list[AttributeDescription]:
        """list of attribute descriptions.
        'include_specialized' is ignored for non-persistent BOs"""
        cls_cols = copy.copy(cls._attributes.get(cls.__name__, []))
        assert cls.__base__ is not None, "BOBase.__base__ is None"
        for base in cls.__bases__:
            if issubclass(base, BOBase):
                cls_cols = base.attribute_descriptions() + cls_cols
        return cls_cols

    @classmethod
    def primary_key(cls) -> str:
        "Name of the primary key attribute"
        for description in cls.attribute_descriptions():
            if (
                description.constraint == BOColumnConstraint.BOC_PK
                or description.constraint == BOColumnConstraint.BOC_PK_INC
            ):
                return description.name
        raise ValueError(f"No primary key defined for {cls.__name__}")

    @classmethod
    def references(cls) -> list[str | type[BOBaseBase] | None]:
        "list of business objects referenced by this class"
        return [  # type: ignore[return-value]
            a.constraint_values.get("relation")
            for a in cls.attribute_descriptions()
            if a.data_type == BOBaseBase and a.constraint == BOColumnConstraint.BOC_FK
        ]

    @classmethod
    def referenced_by(cls) -> list[tuple[type[BOBaseBase], AttributeDescription]]:
        "list of business objects attribute descriptions referencing this class"
        referencing_attributes = []
        for bo_cls in cls._business_objects.values():
            for attr_desc in bo_cls.attribute_descriptions():
                if (
                    attr_desc.data_type == BOBaseBase
                    and attr_desc.constraint == BOColumnConstraint.BOC_FK
                    and attr_desc.constraint_values.get("relation") == cls
                ):
                    referencing_attributes.append((bo_cls, attr_desc))
        # LOG.debug(f"{cls.__name__} is referenced by: {referencing_attributes}")
        return referencing_attributes

    @classmethod
    async def count_rows(cls, conditions: Optional[dict] = None) -> int:
        """Count the number of existing business objects in the DB table matching the conditions"""
        raise NotImplementedError("count_rows not implemented")

    @classmethod
    async def get_matching_ids(cls, conditions: dict | None = None) -> list[int]:
        """Get the ids of business objects matching the conditions"""
        raise NotImplementedError("get_matching_ids not implemented")

    @classmethod
    async def get_matching_objects(
        cls,
        conditions: dict | None = None,
        attributes: list[str] | None = None,
        session: Optional[SessionBase] = None,
        db_conn: Optional[ConnectionBaseClass] = None,
    ) -> list["BOBase"]:
        """Get the business objects matching the conditions"""
        raise NotImplementedError("get_matching_objects not implemented")

    @classmethod
    def subscribe_to_creation(cls, callback: BOCallback):
        """Register a callback to be called when a new instance is created.
        Return a unique id that can be used to unsubscribe."""
        if not callable(callback):
            raise ValueError("Callback must be callable")
        subscriber_id = next(cls._last_subscriber_id)
        cls._creation_subscribers[subscriber_id] = callback
        return subscriber_id

    @classmethod
    def unsubscribe_from_creation(cls, callback_id: int):
        """Unregister a callback from the creation list."""
        # LOG.debug(f"Unsubscribing callback {callback_id} from creation subscribers")
        # LOG.debug(f"Current subscribers: {cls._creation_subscribers}")
        if callback_id not in cls._creation_subscribers:
            LOG.warning(
                # pylint: disable=line-too-long
                f"Callback id {callback_id} not in creation subscribers: {cls._creation_subscribers}"
            )
            return
        del cls._creation_subscribers[callback_id]

    @classmethod
    def subscribe_to_all_changes(cls, callback: BOCallback) -> int:
        """Register a callback to be called when any instance of this class changes.
        Return a unique id that can be used to unsubscribe."""
        if not callable(callback):
            raise ValueError("Callback must be callable")
        # Should only subscribe to subclasses, not to BOBase itself
        if cls is BOBase:
            raise ValueError(
                f"Cannot subscribe to changes of BOBase itself (attempted to subscribe to {cls})"
            )
        subscriber_id = next(cls._last_subscriber_id)
        cls._change_subscribers[subscriber_id] = callback
        LOG.log(
            VERBOSE_DEBUG,
            f"BOBase.subscribe_to_all_changes: Subscribed callback '{callable_name(callback)}' ",
        )
        LOG.log(
            VERBOSE_DEBUG,
            f"    with id {subscriber_id} to all changes on {cls.__name__}",
        )
        BOBase.subscriptions_report()
        return subscriber_id

    @classmethod
    def unsubscribe_from_all_changes(cls, callback_id: int):
        """Unregister a callback from the change list by id."""
        if callback_id not in cls._change_subscribers:
            LOG.warning(
                f"Callback id {callback_id} not in change subscribers: {cls._change_subscribers}"
            )
            return
        LOG.log(
            VERBOSE_DEBUG,
            f"BOBase.unsubscribe_from_all_changes: Unsubscribing callback with id {callback_id} "
            f"from all changes on {cls.__name__}",
        )
        del cls._change_subscribers[callback_id]
        BOBase.subscriptions_report()

    def subscribe_to_instance(self, callback: BOCallback) -> int:
        """Register a callback to be called when this instance changes or is deleted."""
        if not callable(callback):
            raise ValueError("Callback must be callable")
        if not isinstance(self._data, BOData):
            raise RuntimeError("Instance has no associated BOData object")
        subscriber_id: int = next(self._data._instance_subscriber_id)
        LOG.log(
            VERBOSE_DEBUG,
            f"BOBase.subscribe_to_instance: Subscribing callback '{callable_name(callback)}' ",
        )
        LOG.log(
            VERBOSE_DEBUG,
            f" -  with id {subscriber_id} to instance {str(self)} with id {self.id}",
        )
        self._data._instance_subscribers[subscriber_id] = {
            "wrapper": weakref.ref(self),
            "callback": callback,
        }
        BOBase.subscriptions_report()
        return subscriber_id

    def unsubscribe_from_instance(self, callback_id: int):
        """Unregister a callback from the instance subscriber list by id."""
        if not isinstance(self._data, BOData):
            raise RuntimeError("Instance has no associated BOData object")
        if (
            callback_id not in self._data._instance_subscribers
            or self._data._instance_subscribers[callback_id]["wrapper"]() is not self
        ):
            LOG.warning(
                f"BOBase.unsubscribe_from_instance_by_id: no subscribers with id {callback_id} for this instance"
            )
            return
        LOG.log(
            VERBOSE_DEBUG,
            f"BOBase.unsubscribe_from_instance: Unsubscribing callback "
            f"with id {callback_id} from instance {str(self)}",
        )
        del self._data._instance_subscribers[callback_id]
        BOBase.subscriptions_report()

    def instance_subscriber_ids(self) -> list[int]:
        if not isinstance(self._data, BOData):
            raise RuntimeError("Instance has no associated BOData object")
        return [
            subscriber_id
            for subscriber_id, subscriber_info in self._data._instance_subscribers.items()
            if subscriber_info["wrapper"]() is self
        ]

    async def business_values_as_dict(
        self, session: Optional[SessionBase] = None
    ) -> dict[str, Any]:
        "dict of BO attribute values with attribute names as keys"
        if self._data is None:
            raise RuntimeError(f"Cannot convert {self} to dict as it has no data")

        value_dict = {k: v for k, v in self._data.items() if k not in ("bo_type",)}
        return value_dict

    # removed unused code to avoid warnings in TransientBusinessObject classes
    # async def fetch(self, id=None, newest=None, session: Optional[SessionBase] = None):
    #     """Fetch the business object from the database by id.
    #     If 'id' is None, fetch the latest version of the object.
    #     If 'newest' is True, fetch the latest version of the object.
    #     """
    #     raise NotImplementedError("fetch not implemented")

    async def store(self, session: Optional[SessionBase] = None):
        """Store pending changes to the business object.
        In addition, the instance subscribers are notified.
        """
        await self._notify_store(session=session)

    async def _notify_store(
        self,
        session: Optional[SessionBase] = None,
        old_values: dict[str, Any] | None = None,
    ):
        old_values = old_values or {}
        self.notify_instance_subscribers(old_values)
        self.__class__.notify_change_subscribers(self, old_values)
        return old_values

    async def insert_self(self, transaction, session: Optional[SessionBase] = None):
        assert self.id is None, "id must be None for insert operation"

    async def update_self(
        self, transaction, session: Optional[SessionBase] = None
    ) -> dict[str, Any]:
        assert self.id is not None, "id must not be None for update operation"
        return {}

    def notify_instance_subscribers(self, old_values: dict[str, Any]):
        """Notify all subscribers of this instance about a change."""
        if not isinstance(self._data, BOData):
            raise RuntimeError("Instance has no associated BOData object")
        LOG.debug(
            f"Notifying {len(self._data._instance_subscribers)} subscribers for {self}"
        )
        if not isinstance(self._data, BOData):
            raise RuntimeError("Instance has no associated BOData object")
        callbacks = {}
        for k, v in self._data._instance_subscribers.items():
            callbacks[k] = v["callback"]
        self.__class__.notify_bo_subscribers(callbacks, self, old_values)

    @classmethod
    def notify_change_subscribers(
        cls, changed_bo: "BOBase", old_values: dict[str, Any]
    ):
        """Notify all subscribers of this class about a change in an instance."""
        # LOG.debug(f"Notifying {len(cls._change_subscribers)} change subscribers for {changed_bo}")
        if len(cls._change_subscribers) == 0:
            return
        cls.notify_bo_subscribers(cls._change_subscribers, changed_bo, old_values)

    @classmethod
    def notify_creation_subscribers(cls, new_bo: "BOBase"):
        """Notify all subscribers of this class about the creation of a new instance."""
        # LOG.debug(f"Notifying {len(cls._creation_subscribers)} creation subscribers for {new_bo}")
        cls.notify_bo_subscribers(cls._creation_subscribers, new_bo, {})

    @classmethod
    def notify_bo_subscribers(
        cls,
        subscriptions: dict[int, BOCallback],
        changed_bo: "BOBase",
        old_values: dict[str, Any],
    ):
        """Notify all subscribers about a change in a business object."""
        # LOG.debug(f"Notifying {len(subscriptions)} subscribers for {changed_bo} with {changed_bo.id=}")
        for callback in subscriptions.values():
            try:
                task = asyncio.create_task(
                    callback(changed_bo, old_values),
                    name=f"subscriber_callback_{callback.__name__}_{changed_bo.id}",
                )
                task.add_done_callback(changed_bo.handle_callback_result)
            except Exception:  # pylint: disable=broad-exception-caught
                LOG.exception(
                    f"Error scheduling callback {callback.__name__} for {changed_bo!r}"
                )

    # pylint: disable=no-member
    @classmethod
    def subscriptions_report(cls):
        "Report current subscriptions to external file"

        # pylint: disable=protected-access
        def subs_repr(subs, bo_id=None) -> list[str]:
            rslt: list[str] = []
            for sub in subs.values():
                s = ""
                if hasattr(sub, "__self__") and hasattr(sub.__self__, "_obj"):
                    ctx = sub.__self__._connection.connection_context
                    s += f"{ctx.get('comp',ctx.get('socket','unknown'))}:"
                    s += f" bo_id={getattr(sub.__self__._obj, 'id', 'unknown')}"
                    s += (
                        f" {('<'+str(id(sub.__self__._obj))[-4:]+'>') if py_id else ''}"
                    )
                elif hasattr(sub, "__self__") and isinstance(sub.__self__, BOBase):
                    s += f"{str(sub.__self__)}{('<'+str(id(sub.__self__))[-4:]+'>') if py_id else ''}"
                elif hasattr(sub, "__name__"):
                    s += f"{sub.__name__}"
                    if bo_id:
                        s += f": {bo_id=}"
                else:
                    s += f"{repr(sub)}"
                rslt.append(s)
            return rslt

        try:
            subs_rep_cfg = App.configuration.get("subscriptions_report", {})
        except:  # pylint: disable=bare-except
            return
        if not isinstance(subs_rep_cfg, dict):
            return
        stats_file = subs_rep_cfg.get("path")
        if not stats_file or not isinstance(stats_file, str):
            return
        subs = {}
        include = subs_rep_cfg.get("incl", [])
        if isinstance(include, str):
            include = [include]
        exclude = subs_rep_cfg.get("excl", [])
        if isinstance(exclude, str):
            exclude = [exclude]
        if not isinstance(include, list) or not isinstance(exclude, list):
            return
        py_id = bool(subs_rep_cfg.get("py_id", False))

        for bo_name, bo_class in [
            (name, cls)
            for name, cls in cls._business_objects.items()
            if name not in exclude and (not include or name in include)
        ]:
            subs[bo_name] = {
                "BO-instances": [f"count={
                    sum(
                        [len(d.wrappers) for d in bo_class._data_objects.values()]
                    )
                }"],
                "bo_data": [f"count={len(bo_class._data_objects)}"],
                "instance subscribers": (
                    [
                        f"count={sum(len(d._instance_subscribers) for d in bo_class._data_objects.values())}"
                    ]
                ),
                "creation subscribers": (
                    [f"count={len(bo_class._creation_subscribers)}"]
                    + subs_repr(bo_class._creation_subscribers)
                ),
                "change subscribers": (
                    [f"count={len(bo_class._change_subscribers)}"]
                    + subs_repr(bo_class._change_subscribers)
                ),
            }
            for key, data_obj in bo_class._data_objects.items():
                for wrapper in data_obj.wrappers:
                    subs[bo_name]["BO-instances"].append(
                        f"bo_id={data_obj._data.get('id','<no id>')}"
                        + (" <" + f"{id(wrapper)}"[-4:] + ">" if py_id else "")  # type: ignore[reportCallIssue]
                    )
                subs[bo_name]["bo_data"].append(
                    (f"{key}"[-4:] + ": ")
                    + f"bo_id={data_obj._data.get('id','<no id>')}"
                    + (" <" + f"{id(data_obj)}"[-4:] + ">" if py_id else "")  # type: ignore[reportCallIssue]
                )
                subs[bo_name]["instance subscribers"] += subs_repr(
                    {
                        k: v["callback"]
                        for k, v in data_obj._instance_subscribers.items()
                    },
                    bo_id=data_obj._data.get("id", "<no id>"),
                )
        # LOG.debug(f"{subs=}")
        try:
            # LOG.log(VERBOSE_DEBUG, f"Writing subscription statistics to {stats_file}")
            with open(stats_file, "w", encoding="utf-8") as f:
                f.write(f"{datetime.now().isoformat()} - BO load report: \n")
                # LOG.log(
                #     VERBOSE_DEBUG, f"{datetime.now().isoformat()} - BO load report: \n"
                # )
                f.write("\n")
                pad = LeftPadder.pad
                f.write(" " * 23)
                for bo in sorted(subs.keys()):
                    f.write(pad(bo))
                f.write("\n")
                f.write("+".rjust(23))
                for bo in sorted(subs.keys()):
                    f.write(pad("=+"))
                f.write("\n")
                items = [i for i in list(subs.values())[0].keys()]
                # LOG.log(VERBOSE_DEBUG, f"items: {items}")
                for item in items:
                    l = 0
                    while True:
                        last = True
                        f.write(f"{item.rjust(20)}: |" if l == 0 else "|".rjust(23))
                        for bo in sorted(subs.keys()):
                            if len(subs[bo][item]) > l:
                                f.write(pad(str(subs[bo][item][l])))
                            else:
                                f.write(pad(" |"))
                            last &= len(subs[bo][item]) <= l + 1
                        if last:
                            break
                        l += 1
                        f.write("\n")
                    f.write("\n")
                    f.write("+".rjust(23))
                    for bo in sorted(subs.keys()):
                        f.write(pad("-+"))
                    f.write("\n")
        except Exception:  # pylint: disable=broad-exception-caught
            LOG.exception(f"Error writing subscription statistics to {stats_file}")


class LeftPadder:
    "Utility class to left-pad a string with spaces for reporting purposes"

    max_length = 10

    @classmethod
    def pad(cls, s: str) -> str:
        "Pad the string s with spaces on the left to align it in a column."
        if len(s) == 2:
            return f"{s[0]*(cls.max_length+2)}{s[1]}"
        cls.max_length = max(cls.max_length, len(s))
        return f" {s.rjust(cls.max_length)} |"


log_exit(LOG)
