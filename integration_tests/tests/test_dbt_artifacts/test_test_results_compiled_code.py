from dbt_project import DbtProject

COLUMN_NAME = "some_column"


def test_test_results_query_is_populated(test_id: str, dbt_project: DbtProject):
    """`elementary_test_results.test_results_query` should hold the compiled test SQL.

    dbt Fusion does not set `compiled_code` on the test node, so the test
    materialization has to fall back to the SQL it is materializing.
    """
    data = [{COLUMN_NAME: None}, {COLUMN_NAME: 1}]
    test_result = dbt_project.test(
        test_id,
        "not_null",
        dict(column_name=COLUMN_NAME),
        data=data,
        test_vars={
            "enable_elementary_test_materialization": True,
            # dbt Fusion does not populate compiled_code on the test node.
            "simulate_test_node_without_compiled_code": True,
        },
    )
    assert test_result["status"] == "fail"

    test_results_query = test_result.get("test_results_query")
    assert test_results_query, "Expected test_results_query to be populated"
    assert COLUMN_NAME in test_results_query
    assert "is null" in test_results_query.lower()
