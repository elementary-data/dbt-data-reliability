"""Helper relations created by the T-SQL test materialization must not outlive the run."""

import json

import pytest
from dbt_project import DbtProject

COLUMN_NAME = "some_column"
DUPLICATE_COUNT = 5


def _duplicates():
    return [{COLUMN_NAME: 1} for _ in range(DUPLICATE_COUNT)] + [{COLUMN_NAME: 2}]


def _run_macro(dbt_project: DbtProject, macro_name: str, **macro_args):
    result = dbt_project.dbt_runner.run_operation(
        f"elementary_tests.{macro_name}", macro_args=macro_args
    )
    assert result, f"run_operation {macro_name} returned no output"
    return json.loads(result[0])


@pytest.mark.only_on_targets(["fabric", "sqlserver"])
def test_failing_test_leaves_no_helper_relations(test_id: str, dbt_project: DbtProject):
    test_result = dbt_project.test(
        test_id,
        "unique",
        dict(column_name=COLUMN_NAME),
        data=_duplicates(),
        test_config={"alias": test_id},
    )

    assert test_result["status"] == "fail"
    # unique uses sum(n_records), which used to materialize an extra table on T-SQL
    assert test_result["failed_row_count"] == DUPLICATE_COUNT
    assert (
        _run_macro(dbt_project, "list_tsql_relations_by_name", identifier=test_id) == []
    )


@pytest.mark.only_on_targets(["fabric", "sqlserver"])
@pytest.mark.parametrize("store_failures_as", ["view", "table"])
def test_store_failures_relation_stays_queryable(
    test_id: str, dbt_project: DbtProject, store_failures_as: str
):
    alias = test_id.replace("[", "_").replace("]", "")
    test_result = dbt_project.test(
        test_id,
        "unique",
        dict(column_name=COLUMN_NAME),
        data=_duplicates(),
        test_config={
            "alias": alias,
            "store_failures": True,
            "store_failures_as": store_failures_as,
        },
    )

    assert test_result["status"] == "fail"
    assert test_result["failed_row_count"] == DUPLICATE_COUNT
    assert (
        _run_macro(dbt_project, "list_tsql_relations_by_name", identifier=alias) == []
    )
    stored = _run_macro(dbt_project, "count_tsql_store_failures_rows", identifier=alias)
    assert stored == {"found": 1, "row_count": 1}
