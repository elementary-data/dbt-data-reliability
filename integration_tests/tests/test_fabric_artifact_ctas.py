"""Elementary's CREATE TABLE AS on Fabric must not leave dbt-fabric helper views behind."""

import json

import pytest
from dbt_project import DbtProject


@pytest.mark.only_on_targets(["fabric"])
def test_artifact_upload_leaves_no_helper_views(test_id: str, dbt_project: DbtProject):
    test_result = dbt_project.test(
        test_id, "not_null", dict(column_name="some_column"), data=[{"some_column": 1}]
    )
    assert test_result["status"] == "pass"

    result = dbt_project.dbt_runner.run_operation(
        "elementary_tests.list_tsql_relations_by_name",
        macro_args={"identifier": "%__dbt_tmp_vw"},
    )
    assert result, "run_operation returned no output"
    assert json.loads(result[0]) == []
