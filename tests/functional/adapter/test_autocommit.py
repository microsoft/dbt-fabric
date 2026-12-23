"""dbt-fabric runs without Warehouse transactions: every statement autocommits and
table models are rebuilt with CREATE TABLE AS SELECT into an intermediate table that
is swapped in by rename. These tests cover the model shapes and leftovers users
reported against the 1.12.0 transactional reload (#453, #468, unit-test fixtures).
"""

import pytest

from dbt.tests.util import run_dbt, run_dbt_and_capture

PLAIN_TABLE_MODEL = """
{{ config(materialized='table') }}
select cast(1 as int) as id, cast('{{ var("label", "first") }}' as varchar(20)) as label
"""

LEADING_CTE_MODEL = """
{{ config(materialized='table') }}
with source as (
    select cast(1 as int) as id, cast('{{ var("label", "first") }}' as varchar(20)) as label
)
select id, label from source
"""

# Fabric accepts these in CREATE TABLE AS SELECT but not inside a view (#468).
NESTED_CTE_MODEL = """
{{ config(materialized='table') }}
with outer_cte as (
    with inner_cte as (
        select cast(1 as int) as id, cast('{{ var("label", "first") }}' as varchar(20)) as label
    )
    select id, label from inner_cte
)
select id, label from outer_cte
"""

ORDER_BY_MODEL = """
{{ config(materialized='table') }}
select cast(1 as int) as id, cast('{{ var("label", "first") }}' as varchar(20)) as label
order by id
"""

OPTION_MODEL = """
{{ config(materialized='table') }}
select cast(1 as int) as id, cast('{{ var("label", "first") }}' as varchar(20)) as label
option (label = 'dbt_fabric_option_model')
"""

REBUILT_MODELS = {
    "leading_cte_model.sql": LEADING_CTE_MODEL,
    "nested_cte_model.sql": NESTED_CTE_MODEL,
    "order_by_model.sql": ORDER_BY_MODEL,
    "option_model.sql": OPTION_MODEL,
}

UNIT_MODEL = "select cast(1 as int) as id"

UNIT_TEST_YML = """
unit_tests:
  - name: unit_fixture_cleanup
    model: unit_model
    given: []
    expect:
      rows:
        - {id: 1}
"""


def _object_id(project, relation_name):
    return project.run_sql(
        f"select object_id('{project.test_schema}.{relation_name}')", fetch="one"
    )[0]


def _label(project, relation_name):
    return project.run_sql(
        f"select label from {project.test_schema}.{relation_name} where id = 1", fetch="one"
    )[0]


def _schema_objects_like(project, pattern):
    return [
        row[0]
        for row in project.run_sql(
            f"""
            select o.name
            from sys.objects o
            join sys.schemas s on s.schema_id = o.schema_id
            where s.name = '{project.test_schema}' and o.name like '{pattern}'
            """,
            fetch="all",
        )
    ]


def _run_twice_with_new_data(project, model_name):
    run_dbt(["run", "-s", model_name])
    _, logs = run_dbt_and_capture(
        ["--debug", "run", "-s", model_name, "--vars", "{label: second}"]
    )
    assert _label(project, model_name) == "second"
    return logs


class TestTablesRebuiltWithoutTransactions:
    """No transaction is opened and tables are always rebuilt."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "plain_model.sql": PLAIN_TABLE_MODEL,
            "unit_model.sql": UNIT_MODEL,
            "unit_tests.yml": UNIT_TEST_YML,
            **REBUILT_MODELS,
        }

    def test_table_is_rebuilt_without_transactions(self, project):
        run_dbt(["run", "-s", "plain_model"])
        original_object_id = _object_id(project, "plain_model")

        logs = _run_twice_with_new_data(project, "plain_model")

        assert _object_id(project, "plain_model") != original_object_id
        assert "BEGIN TRANSACTION" not in logs
        assert _schema_objects_like(project, "plain_model__dbt%") == []

    @pytest.mark.parametrize(
        "model_name",
        ["leading_cte_model", "nested_cte_model", "order_by_model", "option_model"],
    )
    def test_model_sql_succeeds_on_every_run(self, project, model_name):
        _run_twice_with_new_data(project, model_name)

    def test_unit_test_fixture_is_dropped(self, project):
        run_dbt(["test", "-s", "unit_model"])
        assert _schema_objects_like(project, "%__dbt_tmp") == []
        run_dbt(["test", "-s", "unit_model"])
