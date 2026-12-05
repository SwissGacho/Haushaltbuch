"""Data descriptors used in business objects"""

from ast import TypeAlias
from dataclasses import dataclass
import json
from enum import EnumType, Flag, StrEnum, auto
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any, Callable, Coroutine, TypeAlias
import sys

from core.app_logging import getLogger, log_exit
from core.exceptions import ConfigurationError, OperationalError

LOG = getLogger(__name__)

from core.app import App
from business_objects.bo_semantic_role import BOSemanticRole
from business_objects.business_attribute_base import BaseFlag


class AttributeType(StrEnum):
    """Attribute type identifiers for business objects."""

    ATYPE_INT = "int"
    ATYPE_STR = "str"
    ATYPE_DATE = "date"
    ATYPE_DECIMAL = "decimal"
    ATYPE_DATETIME = "datetime"
    ATYPE_DICT = "dict"
    ATYPE_LIST = "list"
    ATYPE_FLAG = "flag"
    ATYPE_RELATION = "relation"


class AttributeAccessLevel(StrEnum):
    """Access level of a business object attribute for the frontend."""

    AAL_WRITE_ONLY = "write_only"
    AAL_READ_ONLY = "read_only"
    AAL_READ_WRITE = "read_write"


class BOColumnConstraint(Flag):
    """Column flag of a BO attribute"""

    BOC_NONE = 0
    BOC_NOT_NULL = auto()
    BOC_PK = auto()
    BOC_INC = auto()
    BOC_PK_INC = auto()
    BOC_FK = auto()
    BOC_UNIQUE = auto()
    BOC_DEFAULT = auto()
    BOC_CURRENT_TS = auto()
    BOC_DEFAULT_CURR = auto()
    BOC_ON_UPDATE_CURR = auto()


@dataclass(frozen=True)
class AttributeDescription:
    """Description of a business object attribute"""

    name: str
    data_type: type
    constraint: BOColumnConstraint
    constraint_values: "dict[str, BOSemanticRole | type[BOBaseBase] | EnumType]"
    attribute_type: AttributeType
    access_level: AttributeAccessLevel


class BOBaseBase:
    "Base for BOBase to circumvent circular import"

    _attributes: dict[str, list[AttributeDescription]]

    def __init__(self, *args, bo_id: int | None = None, **attributes) -> None:
        pass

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
        "Register an attribute in the business object descriptor"

    @classmethod
    def navigation_header(
        cls, ref: AttributeDescription | str | None = None
    ) -> dict[str, str] | None:
        """Return a navigation header for this business object class.
        'ref' can be used to specify a reference name if this BO is referenced by another BO.
        Return None if this BO should not be included in the navigation."""
        raise NotImplementedError

    @classmethod
    def attribute_descriptions(cls) -> list[AttributeDescription]:
        "list of attribute descriptions"
        raise NotImplementedError

    @classmethod
    def bo_type_name(cls) -> str:
        "Get the name of this business object type"
        return cls._name()

    @classmethod
    def attributes_as_dict(cls) -> dict[str, type]:
        "Get the attributes of this business object as a dictionary"
        raise NotImplementedError

    @classmethod
    def _name(cls) -> str:
        return cls.__name__.lower()

    def get_data[T](self, bo_descriptor: "_PersistentAttr[T]") -> T | None:
        "Get the value of an attribute from the business object data"
        raise NotImplementedError

    def set_data[T](self, bo_descriptor: "_PersistentAttr[T]", value: T) -> None:
        "Set the value of an attribute in the business object data"
        raise NotImplementedError


BOCallback: TypeAlias = Callable[
    [BOBaseBase, dict[str, Any]], Coroutine[Any, Any, None]
]


class _PersistentAttr[T]:
    def __init__(
        self,
        constraint: BOColumnConstraint = BOColumnConstraint.BOC_NONE,
        access_level: AttributeAccessLevel = AttributeAccessLevel.AAL_READ_WRITE,
        **constraint_values,
    ) -> None:
        if "semantic_role" not in constraint_values:
            constraint_values["semantic_role"] = BOSemanticRole.RAW
        self._constraint = constraint
        self._constraint_values = constraint_values
        self.my_name: str | None = None
        self.access_level: AttributeAccessLevel = access_level

    @classmethod
    def attribute_type(cls) -> AttributeType:
        "Attribute type as string"
        LOG.warning("attribute_type not implemented")
        raise NotImplementedError

    @classmethod
    def data_type(cls):
        "Datatype of attribute"
        raise NotImplementedError

    @property
    def semantic_role(self) -> BOSemanticRole:
        "Semantic role of attribute for frontend"
        return self._constraint_values.get("semantic_role", BOSemanticRole.RAW)

    def __set_name__(self, owner, name):
        self.my_name = name
        # LOG.debug(
        #     f"PersistentAttr.__set_name__({owner=}, {name=})"
        #     f" {self.__class__.data_type()=} {self._flag=} {self._flag_values=}"
        # )
        # assert issubclass(owner, BOBaseBase)
        owner.add_attribute(
            name,
            self.__class__.data_type(),
            self._constraint or BOColumnConstraint.BOC_NONE,
            attribute_type=self.__class__.attribute_type(),
            access_level=self.access_level,
            **(self._constraint_values or {}),
        )

    def __get__(self, obj, objtype=None) -> T:
        if obj is None:
            return self  # type: ignore[return-value]
        return obj.get_data(self)

    def __set__(self, obj, value) -> None:
        if not self.validate(value):
            raise ValueError(
                f"'{value}' invalid to set attribute {self.my_name} "
                f"of type {self.__class__.__name__}"
            )
        obj.set_data(self, value)

    def validate(self, value) -> bool:
        "Validate 'value' for assignability."
        if value is None and BOColumnConstraint.BOC_NOT_NULL in self._constraint:
            raise ValueError(
                f"Value must not be 'None' for 'NOT NULL' attribute {self.my_name}"
            )
        return value is None


# pylint: disable=missing-class-docstring
class BOInt(_PersistentAttr[int]):

    @classmethod
    def attribute_type(cls) -> AttributeType:
        return AttributeType.ATYPE_INT

    @classmethod
    def data_type(cls):
        return int

    def validate(self, value):
        return super().validate(value) or isinstance(value, int)


class BODecimal(_PersistentAttr[Decimal]):

    @classmethod
    def attribute_type(cls) -> AttributeType:
        return AttributeType.ATYPE_DECIMAL

    @classmethod
    def data_type(cls):
        return Decimal

    def __set__(self, obj, value) -> None:
        if isinstance(value, (int, str)):
            try:
                value = Decimal(value)
            except (InvalidOperation, ValueError) as exc:
                raise ValueError(
                    f"'{value}' invalid to set attribute {self.my_name} of type {self.__class__.__name__}"
                ) from exc
        elif isinstance(value, float):
            value = Decimal(str(value))

        return super().__set__(obj=obj, value=value)

    def validate(self, value):
        # pylint: disable=no-member
        if isinstance(value, Decimal):
            try:
                db: Any = App.db
            except (ConfigurationError, ReferenceError) as exc:
                raise OperationalError(
                    f"Decimal validation requires an initialized DB implementation, got error: {exc}"
                ) from exc
            if not db.validate_decimal(value):
                caps = db.decimal_capabilities
                raise ValueError(
                    f"Value '{value}' exceeds decimal capabilities "
                    f"(total_digits={caps.max_total_digits}, scale={caps.max_decimal_scale})"
                )
        return super().validate(value) or isinstance(value, Decimal)


class BOId(BOInt):
    def __set__(self, obj, value):
        raise ValueError(
            f"'{self.my_name}' cannot be assigned directly; use the constructor's "
            "bo_id= parameter to reference an existing object, or let insert/fetch assign it."
        )


class BOStr(_PersistentAttr[str]):

    @classmethod
    def attribute_type(cls) -> AttributeType:
        return AttributeType.ATYPE_STR

    @classmethod
    def data_type(cls):
        return str

    def validate(self, value):
        return super().validate(value) or isinstance(value, str)


class BODatetime(_PersistentAttr[datetime]):

    @classmethod
    def attribute_type(cls) -> AttributeType:
        return AttributeType.ATYPE_DATETIME

    @classmethod
    def data_type(cls):
        return datetime

    def __set__(self, obj, value):
        if isinstance(value, str):
            value = datetime.fromisoformat(value)
        return super().__set__(obj=obj, value=value)

    def validate(self, value):
        return super().validate(value) or isinstance(value, datetime)


class BODate(_PersistentAttr[date]):

    @classmethod
    def attribute_type(cls) -> AttributeType:
        return AttributeType.ATYPE_DATE

    @classmethod
    def data_type(cls):
        return date

    def __set__(self, obj, value):
        if isinstance(value, str):
            value = date.fromisoformat(value)
        return super().__set__(obj=obj, value=value)

    def validate(self, value):
        return super().validate(value) or isinstance(value, date)


class BODict(_PersistentAttr[dict]):

    @classmethod
    def attribute_type(cls) -> AttributeType:
        return AttributeType.ATYPE_DICT

    @classmethod
    def data_type(cls):
        return dict

    def validate(self, value):
        if not isinstance(value, dict):
            return super().validate(value)
        try:
            json.dumps(value, separators=(",", ":"))
        except (ValueError, TypeError, RecursionError) as exc:
            raise TypeError(f"{value} is not serializable by JSON: {exc}") from exc
        return isinstance(value, dict)


class BODescriptorList(_PersistentAttr[list]):

    @classmethod
    def attribute_type(cls) -> AttributeType:
        return AttributeType.ATYPE_LIST

    @classmethod
    def data_type(cls):
        return list

    def validate(self, value):
        if not isinstance(value, list):
            return super().validate(value)
        try:
            json.dumps(value, separators=(",", ":"))
        except (ValueError, TypeError, RecursionError) as exc:
            raise TypeError(f"{value} is not serializable by JSON: {exc}") from exc
        return isinstance(value, list)


class BOSelf:
    "Marker for self-relation in BORelation"


class BORelation(_PersistentAttr[BOBaseBase]):

    @classmethod
    def attribute_type(cls) -> AttributeType:
        return AttributeType.ATYPE_RELATION

    def __init__(
        self,
        relation: type[BOBaseBase] | str | type[BOSelf],
        flag: BOColumnConstraint = BOColumnConstraint.BOC_FK,
        access_level: AttributeAccessLevel = AttributeAccessLevel.AAL_READ_WRITE,
    ) -> None:
        flag |= BOColumnConstraint.BOC_FK
        self._relation: type[BOBaseBase] | str | type[BOSelf] = relation
        if (
            isinstance(relation, type)
            and not issubclass(relation, BOBaseBase)
            and relation is not BOSelf
        ):
            raise TypeError(f"BO relation {relation} should be derived from BOBase.")

        super().__init__(flag, relation=relation, access_level=access_level)

    @classmethod
    def data_type(cls) -> type[BOBaseBase]:
        return BOBaseBase

    def __set_name__(self, owner, name):
        self.my_name = name
        if not isinstance(self._relation, type) or not issubclass(
            self._relation, BOBaseBase
        ):
            if self._relation is BOSelf or self._relation == "Self":
                resolved = owner
            elif isinstance(self._relation, str):
                # Allow to specify relation as string to circumvent circular import issues.
                # Resolve the string to a class here.
                resolved = getattr(sys.modules[owner.__module__], self._relation)
            else:
                resolved = type(None)
            if not issubclass(resolved, BOBaseBase):
                raise TypeError(
                    f"BO relation {resolved} should be derived from BOBase."
                )
            self._relation = resolved
            self._constraint_values["relation"] = resolved
        # LOG.debug(
        #     f"PersistentAttr.__set_name__({owner=}, {name=})"
        #     f" {self.__class__.data_type()=} {self._flag=} {self._flag_values=}"
        # )
        # assert issubclass(owner, BOBaseBase)
        owner.add_attribute(
            name,
            BOBaseBase,
            self._constraint or BOColumnConstraint.BOC_NONE,
            attribute_type=self.__class__.attribute_type(),
            access_level=self.access_level,
            **(self._constraint_values or {}),
        )

    def validate(self, value):
        relation = self._constraint_values.get("relation")
        return (
            super().validate(value)
            or isinstance(relation, type)
            and isinstance(value, relation)
        )

    def __set__(self, obj, value) -> None:
        "Set value of attribute, converting from int (id) if needed"
        relation = self._constraint_values.get("relation")
        assert isinstance(relation, type) and issubclass(relation, BOBaseBase)
        if isinstance(value, str):
            try:
                value = int(value) if value else None
            except ValueError as exc:
                LOG.warning(
                    f"Cannot convert value '{value}' to int for relation {relation}: {exc}"
                )
        elif isinstance(value, dict) and "id" in value:
            # when the frontend updates a relation, the related object is represented as a dict
            LOG.debug(
                f"Converting dict with id {value.get('id')} to {relation} instance"
            )
            value = value.get("id")
        if isinstance(value, int) and isinstance(relation, type):
            value = relation(bo_id=value)
        if isinstance(value, dict):
            if (
                relation
                and isinstance(relation, type)
                and issubclass(relation, BOBaseBase)
            ):
                if value.get("bo_type") == relation._name() and "id" in value:
                    value = relation(bo_id=value["id"])
        # LOG.debug(f"Setting BORelation to {repr(value)} (relation={relation})")
        super().__set__(obj=obj, value=value)


class BOFlag(_PersistentAttr[Flag]):

    @classmethod
    def attribute_type(cls) -> AttributeType:
        return AttributeType.ATYPE_FLAG

    def __init__(
        self,
        flag_type: type[Flag],
        flag: BOColumnConstraint = BOColumnConstraint.BOC_NONE,
        access_level: AttributeAccessLevel = AttributeAccessLevel.AAL_READ_WRITE,
    ) -> None:
        # LOG.debug(f"{flag_type=}; {flag=}")
        if not issubclass(flag_type, BaseFlag):
            raise TypeError("BO Flag should be derived from BaseFlag.")

        super().__init__(flag, flag_type=flag_type, access_level=access_level)

    @classmethod
    def data_type(cls):
        return BaseFlag

    def validate(self, value):
        return super().validate(value) or isinstance(
            value, self._constraint_values["flag_type"]
        )

    def __set__(self, obj, value) -> None:
        """Set value of attribute, converting from str if needed"""
        # LOG.debug(f"Setting BOFlag to {value}")
        if isinstance(value, str):
            value = self._constraint_values["flag_type"].flags(value)
        # LOG.debug(f"   converted BOFlag to {value}")
        super().__set__(obj=obj, value=value)


log_exit(LOG)
