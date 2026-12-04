"""T-SQL test materialization and sampling must work for CTE-based tests without helper views."""

import json

import pytest
from dbt_project import DbtProject

SAMPLE_ROW_COUNT = 3


def _run_macro(dbt_project: DbtProject, macro_name: str, **macro_args):
    result = dbt_project.dbt_runner.run_operation(
        f"elementary_tests.{macro_name}", macro_args=macro_args
    )
    assert result, f"run_operation {macro_name} returned no output"
    return json.loads(result[0])


@pytest.mark.only_on_targets(["fabric", "sqlserver"])
def test_cte_based_test_is_sampled_without_views(test_id: str, dbt_project: DbtProject):
    data = [{"key_a": i, "key_b": 1} for i in range(5) for _ in range(2)]
    test_result = dbt_project.test(
        test_id,
        "dbt_utils.unique_combination_of_columns",
        dict(combination_of_columns=["key_a", "key_b"]),
        data=data,
        test_config={"alias": test_id},
        test_vars={"test_sample_row_count": SAMPLE_ROW_COUNT},
    )
    assert test_result["status"] == "fail"

    samples = [
        json.loads(row["result_row"])
        for row in dbt_project.run_query(dbt_project.samples_query(test_id))
    ]
    assert len(samples) == SAMPLE_ROW_COUNT

    for prefix in (f"{test_id}_vw", "edr_test_sample_"):
        assert (
            _run_macro(dbt_project, "list_tsql_relations_by_name", identifier=prefix)
            == []
        )
