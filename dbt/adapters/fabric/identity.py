"""Fabric IDENTITY column declarations (`meta.identity: auto|insert`)."""

from dataclasses import dataclass
from typing import Any

from dbt_common.exceptions import DbtDatabaseError

IDENTITY_DATA_TYPE = "bigint"
IDENTITY_MODES = ("auto", "insert")


@dataclass(frozen=True)
class IdentityColumn:
    """The single column, if any, declared as `meta.identity: auto|insert`."""

    name: str
    mode: str


def resolve_identity_column(
    raw_columns: dict[str, dict[str, Any]],
    contract_enforced: bool,
) -> IdentityColumn | None:
    """Validate and resolve the model's declared IDENTITY column, if any.

    Fabric Warehouse IDENTITY columns must be `bigint`, support no seed/increment,
    and at most one is allowed per table. Declaration happens via a column's
    `meta.identity` key, which must be the string 'auto' (Fabric assigns the value)
    or 'insert' (the model's own query supplies explicit values).
    """
    identity_columns: list[IdentityColumn] = []
    for raw_column in raw_columns.values():
        meta = raw_column.get("meta") or {}
        if "identity" not in meta:
            continue

        name = str(raw_column.get("name"))
        mode_value = meta["identity"]
        if not isinstance(mode_value, str) or mode_value.strip().casefold() not in IDENTITY_MODES:
            raise DbtDatabaseError(
                f"Invalid `meta.identity` value {mode_value!r} for column {name!r}. "
                "Use `identity: auto` or `identity: insert`."
            )
        mode = mode_value.strip().casefold()

        data_type = str(raw_column.get("data_type") or "").strip().casefold()
        if data_type != IDENTITY_DATA_TYPE:
            raise DbtDatabaseError(
                f"Fabric IDENTITY columns must be declared with data_type: bigint, got "
                f"{raw_column.get('data_type')!r} for column {name!r}."
            )

        identity_columns.append(IdentityColumn(name=name, mode=mode))

    if not identity_columns:
        return None

    if len(identity_columns) > 1:
        names = ", ".join(column.name for column in identity_columns)
        raise DbtDatabaseError(f"Fabric tables support at most one IDENTITY column, got: {names}.")

    identity_column = identity_columns[0]
    if not contract_enforced:
        raise DbtDatabaseError(
            f"Column {identity_column.name!r} declares `meta.identity` but IDENTITY "
            "columns require `contract.enforced: true`."
        )

    return identity_column
