# Changelog

### v1.12.1

## Behavior changes

* **Warehouse transactions and in-place table reloads removed** — 1.12.0 wrapped
  every materialization in a Fabric Warehouse transaction and reloaded unchanged
  tables in place (`TRUNCATE` + `INSERT` through a helper view). Users reported lock
  timeouts, deadlocks between concurrent runs, and models failing from their second
  run. Both are removed and materializations behave like 1.11.1 again: every
  statement autocommits, and table models (and incremental full refreshes) are
  rebuilt with `CREATE TABLE AS SELECT` and swapped in by rename. IDENTITY column
  support, the legacy authentication fix, native column widening, package support
  and dbt Core 1.12 compatibility from 1.12.0 are unchanged. IDENTITY tables are now
  rebuilt on every run instead of reloaded.
  ([#469](https://github.com/microsoft/dbt-fabric/issues/469),
  [#468](https://github.com/microsoft/dbt-fabric/issues/468))

## Fixes

* **Table models failed from their second run** — model SQL that Fabric accepts in
  `CREATE TABLE AS SELECT` but not in a view (nested CTEs, `ORDER BY` without `TOP`,
  `OPTION (...)`) failed once the table existed. Tables are rebuilt with
  `CREATE TABLE AS SELECT` again. ([#468](https://github.com/microsoft/dbt-fabric/issues/468))

* **Lock timeouts and deadlocks against other sessions** — DDL inside the reload
  transaction held catalog locks until `COMMIT`, blocking other dbt runs building
  their relation cache. No transaction is opened anymore.
  ([#469](https://github.com/microsoft/dbt-fabric/issues/469))

* **Unit tests left `__dbt_tmp` fixture tables behind** — the fixture drop ran in a
  transaction that was never committed. It now autocommits.

* **Inline SQL writes rolled back** — `dbt run-operation --sql` writes persist again;
  the dbt Core 1.12.5 limitation listed for 1.12.0 no longer applies.

* **Snapshot validity windows could overlap** — snapshots now use `run_started_at`
  as one literal timestamp per invocation instead of `SYSDATETIME()`. A snapshot
  statement references its time in several CTEs, and Fabric Warehouse can evaluate
  those references to different values, so a closed version's `dbt_valid_to` could
  end after its successor's `dbt_valid_from`. All snapshots in one invocation now
  share the same timestamp. Thanks @SetyLambrecht.
  ([#473](https://github.com/microsoft/dbt-fabric/issues/473),
  [#474](https://github.com/microsoft/dbt-fabric/pull/474))

* **Snapshots could silently omit deletion records** — with `hard_deletes: new_record`,
  each deletion record now gets its own `dbt_scd_id`, so the merge inserts it instead
  of matching it to the version being closed. This does not backfill missing records.
  ([#472](https://github.com/microsoft/dbt-fabric/issues/472))

* **`query_id` missing from adapter responses** — mssql-python clears
  `cursor.messages` on every `nextset()`, and the adapter read them only after
  stepping through all result sets, so the Fabric statement ID never reached
  `adapter_response.query_id`. Messages are now collected from every result set;
  with several statements, the last statement ID is reported. Thanks @mickwd.
  ([#470](https://github.com/microsoft/dbt-fabric/issues/470),
  [#471](https://github.com/microsoft/dbt-fabric/pull/471))

## Not included

* **Relation listing joined on `sys.schemas`**
  ([#476](https://github.com/microsoft/dbt-fabric/pull/476)) — the relation-cache
  query keeps its 1.11.1 form. The proposed join is not blocked by uncommitted DDL,
  but concurrent DDL in other sessions chose it as a deadlock victim, failing runs
  that the 1.11.1 query completes after waiting.

### v1.12.0

## Known limitations

* **Inline SQL writes require an upstream dbt Core fix** — Core 1.12.5 can report
  success for `dbt run-operation --sql` while rolling back transactional writes
  when the connection closes. Normal materializations have separate commit paths.
  Tracked in [dbt-labs/dbt#16784](https://github.com/dbt-labs/dbt/issues/16784).
  Proposed fix: [dbt-labs/dbt#16785](https://github.com/dbt-labs/dbt/pull/16785).
  The fix is pending upstream review, not released or bundled with this adapter;
  Fabric retains rollback-on-close behavior.

## Fixes

* **Additional package gaps** — audit-helper metadata comparison now preserves
  type parameters and all presence flags, handles empty metadata, and passes the
  correct event-time bounds arguments with safely quoted identifiers. Profiler
  results materialize as views, retain fractional averages and wide extrema,
  compute medians per group, and center values for stable standard deviations.
  External-tables schema creation escapes identifiers and dynamic SQL literals;
  refreshed integration coverage uses 0.12.4 and verifies aliased sources.

* **Package compatibility refresh** — aligned the Fabric
  `dbt_expectations` within-record uniqueness override with 0.10.10: retain
  quoted-column lists, order row numbers by their values, delegate missing-value
  filtering, and hash mixed-type values before unpivoting. Corrected integer
  percentage division, list-based standard-deviation grouping, zero-variance
  handling, and failure-row results.
  Grouped-recency tests now support empty grouping lists, cast timestamps before
  aggregation, and report filtered-empty inputs as failures.

* **dbt-date Unix timestamp range and precision** — split integer epochs into
  int-sized day/second/microsecond increments instead of overflowing `DATEADD`,
  and use `DATEDIFF_BIG` for dates beyond 2038. Preserve microsecond precision,
  truncate nanoseconds to Warehouse's supported precision, and provide the
  upstream default `format="seconds"`.

* **Legacy `authentication` aliases broken in token acquisition** — profiles using
  `authentication: ServicePrincipal` or `authentication: fabricnotebook` failed
  with `Unsupported authentication method` because the token provider's
  dispatch logic only recognized the canonical `ActiveDirectoryServicePrincipal`
  and `notebookutils` names. Both legacy aliases are now normalized before
  dispatch, so existing profiles keep working. ([#434](https://github.com/microsoft/dbt-fabric/issues/434))

* **Schema-aware table reload failed for models starting with a CTE** — the
  reload path (unchanged schema on a second run) rendered
  `INSERT INTO t (...) WITH cte AS (...) SELECT ...`, which T-SQL rejects
  because `WITH` must be the first clause of a statement. The model SQL is now
  loaded through a disposable view first, so the `INSERT` selects from the view
  by name instead of inlining a query that may start with `WITH`.
  ([#453](https://github.com/microsoft/dbt-fabric/issues/453))

## Features

* **dbt_artifacts and dbt_constraints integration** — added all 11 artifacts upload
  serializers and Fabric constraint creation, lookup, permission, and rebuild
  lifecycle macros. Artifacts 2.11.1 also needs the included unpublished upstream
  model/configuration patch; adapter dispatch cannot fix those model branches.
  Constraint keys are non-enforced, cross-database foreign keys are rejected,
  and existing nullable columns require contract-driven rebuilds for `NOT NULL`.

* **dbt Core 1.12 support** — raised the minimum requirements to `dbt-core>=1.12.0,<2.0`,
  `dbt-adapters>=1.24.5,<2.0`, and `dbt-common>=1.37.5,<2.0`. The development
  environment now resolves published dbt Core 1.12 patch releases. The lockfile
  pins Core 1.12.5 and adapters 1.24.5 through the configured CFS proxy. Contributor
  setup uses that feed directly, without temporary metadata or environment
  configuration; published runtime dependency requirements remain index-independent.
  This upgrade does not add managed dbt State support.

* **UDF overload validation** — overloaded UDFs introduced in dbt Core 1.12 are
  rejected before executing SQL, preventing an overload from replacing the
  original Fabric function. Define functions with distinct names instead.

* **IDENTITY column support for `materialized='table'` models** — a contract-enforced
  table model can now declare a single `bigint` column as a Fabric `IDENTITY` column
  via `meta.identity: auto` (Fabric assigns the value) or `meta.identity: insert`
  (the model's own query supplies explicit values, written through
  `SET IDENTITY_INSERT ... ON/OFF` and reseeded with `DBCC CHECKIDENT` so later
  `auto` inserts don't collide). Declaring, changing, or removing the identity
  column forces a full table replace; an unchanged identity column still allows
  the normal schema-aware reload (`TRUNCATE` + `INSERT`). Requires
  `contract.enforced: true`; only one identity column is allowed per table, and it
  must be `bigint`. Not yet supported for incremental models.

* **`audit_helper.compare_and_classify_query_results` support** — the macro now runs on Fabric. Requires `dbt-labs/audit_helper` 0.14.0 or newer, plus this `dbt_project.yml` configuration so dbt selects the adapter implementation:

  ```yaml
  dispatch:
    - macro_namespace: audit_helper
      search_order: ["dbt", "audit_helper"]
  ```

  The result is unordered; sort in the query that reads it.

### v1.11.2rc1

## Improvements

* **Warehouse transaction support** — model, seed, snapshot, function, hook,
  grant, constraint, statistics, and table-clone operations now participate in
  dbt-managed `BEGIN`/`COMMIT`/`ROLLBACK` boundaries. Failed table reloads,
  relation replacements, incremental writes, schema changes, seed resets, and
  table or function creation restore the previous target instead of leaving
  partial data or temporary relations. Clone and function grants,
  documentation metadata, and transactional hooks commit with their resources.
  Statements inside an open transaction are not retried individually, avoiding
  replay of non-idempotent work.

* **Transaction-safe metadata queries** — read-only relation, column, index,
  freshness, and catalog queries no longer open transactions. This prevents
  adapter introspection during operations such as
  `dbt_external_tables.stage_external_sources` from accidentally owning and
  rolling back subsequent DDL when the operation connection closes.

* **Schema-aware full refreshes** — table models and incremental models running with
  `--full-refresh` preserve the existing table object when its ordered schema, identity
  properties, and `cluster_by` layout are unchanged. The adapter performs an atomic
  `TRUNCATE` and full reload, retaining object-bound metadata and optimization history.
  Named primary-key, unique, and foreign-key constraints are reconciled transactionally.
  Schema, identity, physical-layout, or non-reconcilable custom-constraint changes use an
  atomic CTAS/drop/rename replacement.

* **Native column widening** — `fabric__alter_column_type` issues a single
  `ALTER TABLE ... ALTER COLUMN`, restating the column's nullability and collation, instead of
  copying the whole target into a scratch table and back for every changed column. Widening a
  column — `varchar(8000)` to `varchar(max)`, for example — is a metadata-only change in Fabric
  Warehouse, so the table and its rows stay in place. dbt no longer rebuilds a model to change a
  column type: identity columns and columns whose nullability cannot be read are refused up
  front, and anything else the warehouse cannot apply as metadata-only — a narrowing, an
  incompatible type, a clustering column, or a column carrying manually created statistics,
  including those from the `statistics` config — is rejected by the warehouse and has to be
  applied with `dbt run --full-refresh` or by dropping the statistics first. Resolves
  [#451](https://github.com/microsoft/dbt-fabric/issues/451).

## Bug Fixes

* **Removed the `check_for_nested_cte` heuristic** — the table materialization no longer
  counts occurrences of `with ` in the model query to decide whether a contract-enforced
  model may be built. That count also matched comments, string literals and table hints,
  so models were rejected at compile time over SQL the adapter never had to judge.
  Contract-enforced models take the contract path based on the contract flag alone, and
  dbt's schema validation and the warehouse report whatever they reject. Resolves
  [#387](https://github.com/microsoft/dbt-fabric/issues/387).
* **`varchar(max)` compared as the narrowest column** — Fabric reports the length of a
  `varchar(max)` column as `-1`, which the inherited size comparison read as narrower than every
  explicit length. Incremental models and snapshots now widen a column to `varchar(max)` instead
  of silently leaving it too narrow, and `on_schema_change: sync_all_columns` no longer schedules
  a narrowing of a target that is already `varchar(max)`. Resolves
  [#451](https://github.com/microsoft/dbt-fabric/issues/451).

* **Service principal authentication with `mssql-python`** — retain support for the
  `ServicePrincipal` profile alias and stop adding the unsupported `Authority Id`
  connection-string keyword. `ActiveDirectoryServicePrincipal` now uses the
  `Authentication`, `UID`, and `PWD` fields supported by `mssql-python`. Resolves
  [#434](https://github.com/microsoft/dbt-fabric/issues/434).

* **Obsolete dbt-utils `*_where` test overrides** — `dbt_utils.relationships_where` now
  dispatches to the upstream macro, which has used T-SQL-safe `1=1` condition defaults since
  dbt-utils 0.7.0 and reports the same failure columns as other adapters. The unreachable
  `fabric__test_not_null_where` and `fabric__test_unique_where` overrides are removed;
  dbt-utils dropped both tests in 1.0.0. Resolves
  [#446](https://github.com/microsoft/dbt-fabric/issues/446).

### v1.11.0

## Features

* Added dbt Core 1.11 support, including first-class SQL scalar UDF resources in Fabric Data Warehouse. Functions participate in DAG execution, can be referenced with `function()`, support default arguments, and are discoverable through the adapter relation cache.

## Dependencies

* Bumped `dbt-core` requirement from `>=1.10.0` to `>=1.11.0`.
* Bumped `dbt-adapters` requirement from `>=1.10.0,<2.0` to `>=1.15.5,<2.0`.
* Updated the development environment to track the dbt Core `1.11.latest` branch.

### v1.10.0

## Features

* **Sample mode (`--sample` flag)** — supported by virtue of the existing `microbatch` incremental strategy implementation. Developers can run `dbt run --sample="3 days"` (or a static date range) to build time-bounded slices of models, reducing dev/CI runtimes and warehouse cost. Set `event_time` on sampled models to the timestamp field used for windowing. Resolves [#313](https://github.com/microsoft/dbt-fabric/issues/313).

## Dependencies

* Bumped `dbt-core` requirement from `>=1.8.0` to `>=1.10.0`
* Bumped `dbt-adapters` requirement from `>=1.1.1,<2.0` to `>=1.10.0,<2.0`
* Added Python 3.12 classifier

### v1.9.10

## Features

* **Incremental merge: `delete_not_matched_by_source`** — adds `WHEN NOT MATCHED BY SOURCE THEN DELETE` to the T-SQL MERGE statement. Deletes rows in the target whose `unique_key` is absent from the source relation. Use when the incremental model returns the complete current dataset (not a delta). Set `delete_not_matched_by_source: true` in the model config alongside `incremental_strategy: merge`. Resolves [#361](https://github.com/microsoft/dbt-fabric/issues/361).

* **Incremental merge: `delete_condition`** — issues a `DELETE … FROM … INNER JOIN … WHERE` statement after the MERGE, removing target rows that match the source on `unique_key` and satisfy a user-supplied SQL expression. Use for soft-delete patterns where the source carries a delete-flag column. Set `delete_condition: "DBT_INTERNAL_SOURCE.is_deleted = 1"` (or equivalent) in the model config alongside `incremental_strategy: merge`. Resolves [#361](https://github.com/microsoft/dbt-fabric/issues/361).

## Bug Fixes

* **`fabric__split_part` macro** — replaced invalid CTE-inside-SELECT-clause with a derived-table subquery, and fixed a double-comma syntax error in the CTE SELECT list. `split_part()` now works correctly as a scalar column expression. Resolves [#358](https://github.com/microsoft/dbt-fabric/issues/358).

* **Source freshness failures on Fabric Lakehouse** — `fabric__get_relation_last_modified` now emits `USE DATABASE` before the query (was missing, causing cross-database resolution failures) and casts `o.modify_date` to `datetime2(3)` explicitly. A new `fabric__collect_freshness` macro overrides dbt's default using `TRY_CAST(loaded_at_field AS datetime2(3))`, safely handling Lakehouse sources where datetime columns are stored as `VARCHAR` (e.g. Debezium CDC timestamps). Addresses [#364](https://github.com/microsoft/dbt-fabric/pull/364).

## Improvements

* **Suppress spurious ROLLBACK on connection close** — overrides `close()` in `FabricConnectionManager` to set `transaction_open = False` before delegating to the parent. With `autocommit=True` there is nothing to roll back; the parent's ROLLBACK call was blocking for up to 11 minutes on Fabric Warehouse when concurrent DDL held catalog locks. Resolves [#362](https://github.com/microsoft/dbt-fabric/issues/362).

* **Retry `list_relations_without_caching` on failure** — overrides `list_relations_without_caching` in `FabricAdapter` with exponential back-off retry (1 s, 2 s, 4 s … capped at 30 s), using the existing `retries` credential. When `query_timeout` is set and a blocked catalog read times out, the adapter retries rather than failing the run immediately. Resolves [#362](https://github.com/microsoft/dbt-fabric/issues/362).

* **Configurable connection pooling** — adds a `pooling` credential (`true` by default, matching the previous hardcoded behaviour). Set `pooling: false` to disable pyodbc connection pooling, useful when routing through a proxy or when pool reuse contributes to catalog-lock contention. Resolves [#362](https://github.com/microsoft/dbt-fabric/issues/362).

* **Performance guidance for large projects** — added a README section recommending `cache_selected_only: true`, low thread counts (4–8), and `query_timeout` for projects with 500+ models or concurrent dbt runs on the same warehouse. Resolves [#362](https://github.com/microsoft/dbt-fabric/issues/362).

* **Push schema filters into CTE source branches** — moved the `WHERE SCHEMA_NAME(...) like` predicate from the outer `select * from base` into each individual `sys.tables` and `sys.views` branch in `fabric__list_relations_without_caching` and `fabric__get_relation_without_caching`. Filtering at the source narrows catalog scans and reduces exposure to row-level lock contention from concurrent DDL. Addresses [#365](https://github.com/microsoft/dbt-fabric/pull/365).

* **macOS Apple Silicon install guidance** — added a collapsible macOS (Apple Silicon) section to the README explaining the `libodbc.2.dylib` / `libodbc.3.dylib` version mismatch between `pyodbc` wheels and modern Homebrew unixODBC, with both the recompile fix and the symlink workaround. Resolves [#351](https://github.com/microsoft/dbt-fabric/issues/351).

* **`pyodbc` import error message** — wrapped `import pyodbc` in a `try/except ImportError` that re-raises with a clear, actionable error message (including the fix commands) before dbt's error handling can obscure it. Resolves [#351](https://github.com/microsoft/dbt-fabric/issues/351).

### V1.8.7
* Improving table materialization to minimize downtime #189
* Handling temp tables in incremental models #188
* Add label support to filter queries #181
* Addressed bug - incremental models cannot full refresh #179
* Addressed bug - #197, dbt test incorrect syntax with macro helpers.sql

### v1.8.0rc2

## Bug Fixes
* Remove dbt-adapters requirement in setup.py, and specify commit SHA of dbt-core and dbt-adapters in dev_requirements.txt, to fix `make dev`
* Fix failing test `tests/functional/adapter/test_query_comment.py::TestMacroArgsQueryComments::test_matches_comment` to use correct dbt_version, see [dbt-core](https://github.com/dbt-labs/dbt-core/blob/main/tests/functional/adapter/query_comment/test_query_comment.py)

### v1.8.0rc1

## Features

Supporting dbt-core 1.8.0

## Bug fixes

* Refactor relations to query from sys catalog instead of information schema causing concurrency issues when running multiple threads in parallel (https://github.com/microsoft/dbt-fabric/issues/52).

## Enhancements

[Decouple imports](https://github.com/dbt-labs/dbt-adapters/discussions/87) to common dbt core and dbt adapter interface packages for future maintainability and extensibility.

* Bump adapter packages
    - from pyodbc>=4.0.35,<5.1.0" to pyodbc>=4.0.35,<5.2.0

> From now on, Apple-silicon users don't have to locally build pyodbc, because M1, M2 binaries is included in pyodbc from 5.1.0 onwards!


* Bump dev requirements
    - from pytest~=7.4. to pytest~=8.0.1
    - from twine~=4.0.2 to twine~=5.0.0
    - from pre-commit~=3.5.0 to pre-commit~=3.6.2

### v1.7.3

## Enhancements

* Overwritten view adapter materialization and made improvements.
* Overwritten table adapter materizalization and made improvements in handling model level constraints
* Made Constraint name mandatory
* Added several macros to manage indexes, dropping table dependencies and managing model level constraints
* Bump dbt-tests-adapter requirement from ~=1.7.3 to ~=1.7.4
* Bump py-test adapter requirement from ~=pytest==7.4.3 to ~=pytest==7.4.4
* Bump precommit adapter requirement from ~=pre-commit==3.5.0 to ~=pre-commit==3.6.0

### v1.7.2

## Bug Fixes
* Addressed issue [#53](https://github.com/microsoft/dbt-fabric/issues/101) - "The server supports a maximum of 2100 parameters" by reducing the batch size by 1 if number of insert value parameters exceed 2100.
* Added bytearry data type code support along bytes for varbinary sql datatype.

## Enhancements
* Bump dbt-tests-adapter requirement from ~=1.7.2 to ~=1.7.3
* Bump actions/setup-python from 4 to 5

### v1.7.1

## Features

* Added capability support structure in fabric adapter
* Added metadata freshness checks
* Updated catalog fetch performance improvements to handle relations with many pre-existing objects
* Added dbt-show support to 1.7.1

## Enhancements

* improve connection manager logging
* Added metadata freshness checks tests
* Added capability support tests
* Added catalog fetch performance improvements
* Added dbt show's --limit flag tests
* Added storing test failures tests

### v1.6.1

## Features

* Fabric DW now supports sp_rename. Starting v1.6.1 sp_rename is metadata operation
* Enabled table clone feature

## Enhancements

* Addressed [Issue 53](https://github.com/microsoft/dbt-fabric/issues/53)
* Added explicit support for [Issue 76 - ActiveDirectoryServicePrincipal authentication](https://github.com/microsoft/dbt-fabric/issues/74)
* Removed port number support in connection string as it is no longer required in Microsoft Fabric DW
* Removed MSI authentication as it does not make sense for Microsoft Fabric.
* Table lock hints are not supported by Fabric DW
* Supported authentication modes are ActiveDirectory* and AZ CLI

### v1.7.0

## Features

* Supporting dbt-core 1.7.2

## Dependencies

* Bump from pytest==7.4.2 to pytest==7.4.3
* Bump from pre-commit==3.4.0 to 3.5.0
* Bump from dbt-tests-adapter~=1.6.2 to 1.7.2
* Bump from wheel==0.41.1 to 0.41.1

### v1.6.0

## Features

* Supporting dbt-core 1.6.2
* Adding limit - new args to adapter.execute() function
* Added tests related to dbt-debug to test --connection parameter
* Added adapter zone tests

## Dependencies

* Bump from pytest==7.4.0 to pytest==7.4.2
* Bump from pre-commit==3.3.3 to 3.4.0
* Bump from dbt-tests-adapter~=1.5.2 to 1.6.2
* Bump from actions@v3 to v4
* Bump from build-push-action@v4.0.0 to 4.2.1
### v1.5.0

Releasing 1.5 version for dbt-cloud integration.

### v1.5.0-rc1

* Upgraded dbt-fabric adapter to match dbt-core & dbt-tests-adapter version 1.5.2.
* Added constraint support to dbt-fabric adapter.
    * Check constraints are not supported.
    * Column & model constraints are not supported in CREATE TABLE command by Microsoft Fabric Data Warehouse. Column and model constraints are implemented by ALTER TABLE ADD Constraints command.
    * user-defined names for constraints are not currently supported. naming is handled by the adapter, until `SP_RENAME` is supported in Fabric
    * Added tests related to constraints.
* Bumped wheel, precommit, docker package versions.


### v1.4.0-rc3

Updated connection property to track dbt telemetry by Microsoft.

### v1.4.0-rc2

Fixed view rename relation macro.
Bumped required python packages versions.

### v1.4.0-rc1

Requires dbt 1.4.5 and previous versions are not supported by Fabric Data Warehouse. Microsoft is actively releasing/adding T-SQL support. Please raise issues in case of any bugs.

#### DBT Supported features
- All materializations and resource features such as Tables, Views, Seeds, sources, tests and dbt docs are supported.
- Advanced features such as incremental and snapshot features may work but are not planned to support in 1.4.5.

We recommend you to read Microsoft Fabric Data Warehouse [documentation](https://review.learn.microsoft.com/en-us/fabric/data-warehouse/?branch=main) before using the adapter.

#### Important things to consider when using dbt-fabric adapter
- SQL/Basic authentication is not supported by Fabric Data Warehouse. CLI and Service Principal authentication are currently supported.
- Please review the [T-SQL commands](https://review.learn.microsoft.com/en-us/fabric/data-warehouse/tsql-surface-area#limitations) not supported in Fabric Data Warehouse. Some of T-SQL commands such as ALTER TABLE ADD/ALTER/DROP COLUMN, MERGE, TRUNCATE, SP_RENAME are supported by dbt-fabric adapter using CTAS, DROP and CREATE commands.
- Many data types are supported and a few aren't. Please review [this](https://review.learn.microsoft.com/en-us/fabric/data-warehouse/data-types?branch=main) link for supported and unsupported data types.

#### Unsupported features
- nolock
- provisioning and granting access to basic user (sql server authentication)
- CTAS supports select on views/tables with underlying table definition. CREATE TABLE AS SELECT 1 AS Id - is not supported.
- datetime data type
- SP_RENAME
