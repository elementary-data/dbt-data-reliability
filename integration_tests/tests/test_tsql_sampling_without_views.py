"""T-SQL test materialization and sampling must work for CTE-based tests without helper views."""

import json

import pytest
from dbt_project import DbtProject

SAMPLE_ROW_COUNT = 3


def _elementary_views(dbt_project: DbtProject):
    query = """
        select v.name
        from sys.views v
        where v.schema_id = (
            select schema_id from sys.objects
            where object_id = object_id('{{ ref("elementary_test_results") }}')
        )
    """
    return {row["name"] for row in dbt_project.run_query(query)}


@pytest.mark.only_on_targets(["fabric", "sqlserver"])
def test_cte_based_test_is_sampled_without_views(test_id: str, dbt_project: DbtProject):
    views_before = _elementary_views(dbt_project)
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

    new_views = _elementary_views(dbt_project) - views_before
    assert not [
        v for v in new_views if v == f"{test_id}_vw" or v.startswith("edr_test_sample_")
    ]
