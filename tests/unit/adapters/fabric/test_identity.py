import pytest
from dbt_common.exceptions import DbtDatabaseError

from dbt.adapters.fabric.identity import IdentityColumn, resolve_identity_column


def _raw_column(name="id", data_type="bigint", meta=None):
    return {"name": name, "data_type": data_type, "meta": meta or {}}


class TestResolveIdentityColumn:
    def test_no_identity_declared_returns_none(self):
        columns = {"id": _raw_column(), "name": _raw_column(name="name", data_type="varchar")}

        assert resolve_identity_column(columns, contract_enforced=True) is None

    @pytest.mark.parametrize("mode", ["auto", "AUTO", " auto ", "insert", "INSERT"])
    def test_valid_modes_resolve(self, mode):
        columns = {"id": _raw_column(meta={"identity": mode})}

        identity_column = resolve_identity_column(columns, contract_enforced=True)

        assert identity_column == IdentityColumn(name="id", mode=mode.strip().casefold())

    def test_invalid_mode_string_is_rejected(self):
        columns = {"id": _raw_column(meta={"identity": "yes"})}

        with pytest.raises(DbtDatabaseError, match="Invalid `meta.identity` value"):
            resolve_identity_column(columns, contract_enforced=True)

    def test_boolean_true_is_rejected(self):
        """The user explicitly requires string `auto`/`insert`, not a boolean."""
        columns = {"id": _raw_column(meta={"identity": True})}

        with pytest.raises(DbtDatabaseError, match="Invalid `meta.identity` value"):
            resolve_identity_column(columns, contract_enforced=True)

    def test_non_bigint_data_type_is_rejected(self):
        columns = {"id": _raw_column(data_type="int", meta={"identity": "auto"})}

        with pytest.raises(DbtDatabaseError, match="must be declared with data_type: bigint"):
            resolve_identity_column(columns, contract_enforced=True)

    def test_multiple_identity_columns_are_rejected(self):
        columns = {
            "id": _raw_column(meta={"identity": "auto"}),
            "order_id": _raw_column(name="order_id", meta={"identity": "auto"}),
        }

        with pytest.raises(DbtDatabaseError, match="at most one IDENTITY column"):
            resolve_identity_column(columns, contract_enforced=True)

    def test_identity_without_contract_is_rejected(self):
        columns = {"id": _raw_column(meta={"identity": "auto"})}

        with pytest.raises(DbtDatabaseError, match="require `contract.enforced: true`"):
            resolve_identity_column(columns, contract_enforced=False)

    def test_empty_columns_mapping_returns_none(self):
        assert resolve_identity_column({}, contract_enforced=True) is None
