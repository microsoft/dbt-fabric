import pytest

from dbt.tests.util import run_dbt

_snapshot_sql = """
{% snapshot snapshot_quoted_literals %}
    {{
        config(
            unique_key='id',
            strategy='check',
            check_cols=['name'],
        )
    }}
    select 1 as id, 'O''Brien' as name
{% endsnapshot %}
"""

_read_snapshot_sql = """
select name, dbt_scd_id
from {schema}.snapshot_quoted_literals
"""


class TestSnapshotQuotedLiterals:
    @pytest.fixture(scope="class")
    def snapshots(self):
        return {"snapshot_quoted_literals.sql": _snapshot_sql}

    def test_snapshot_preserves_escaped_single_quotes(self, project):
        assert len(run_dbt(["snapshot"])) == 1

        [(name, scd_id)] = project.run_sql(_read_snapshot_sql, fetch="all")
        assert name == "O'Brien"
        assert scd_id

        assert len(run_dbt(["snapshot"])) == 1
        [(name_after_rerun, scd_id_after_rerun)] = project.run_sql(_read_snapshot_sql, fetch="all")
        assert name_after_rerun == name
        assert scd_id_after_rerun == scd_id
