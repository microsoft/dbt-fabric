import re

import pytest

from dbt.tests.util import run_dbt

STATEMENT_ID = re.compile(r"^[0-9A-Fa-f-]{36}$")


class TestAdapterResponseQueryId:
    """Fabric reports a statement ID per request; it must reach `query_id` (#470).

    Fabric sends no statement ID for CREATE VIEW, so views are only checked to not fail.
    """

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "query_id_table.sql": "{{ config(materialized='table') }} select 1 as a",
            "query_id_incremental.sql": (
                "{{ config(materialized='incremental', unique_key='a') }} select 1 as a"
            ),
            "query_id_view.sql": "{{ config(materialized='view') }} select 1 as a",
        }

    def _query_ids(self):
        results = run_dbt(["run"])
        return {result.node.name: result.adapter_response.get("query_id") for result in results}

    def test_query_id_is_reported(self, project):
        # The second run takes the incremental merge path rather than the initial CTAS.
        for query_ids in (self._query_ids(), self._query_ids()):
            assert set(query_ids) == {"query_id_table", "query_id_incremental", "query_id_view"}
            for name in ("query_id_table", "query_id_incremental"):
                query_id = query_ids[name]
                assert query_id is not None and STATEMENT_ID.match(query_id), (name, query_id)
            view_id = query_ids["query_id_view"]
            assert view_id is None or STATEMENT_ID.match(view_id), view_id
