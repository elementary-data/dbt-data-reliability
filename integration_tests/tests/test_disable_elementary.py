import pytest
from dbt_project import DbtProject

COLUMN_NAME = "some_column"


def test_running_dbt_tests_without_elementary(test_id: str, dbt_project: DbtProject):
    data = [{COLUMN_NAME: "hello"}]
    test_result = dbt_project.test(
        test_id,
        "not_null",
        dict(column_name=COLUMN_NAME),
        data=data,
        elementary_enabled=False,
    )
    assert test_result["status"] == "pass"


@pytest.mark.parametrize(
    "test_name, test_args",
    [
        ("volume_threshold", {"timestamp_column": COLUMN_NAME}),
        ("exposure_schema_validity", {}),
        pytest.param(
            "json_schema",
            {"column_name": COLUMN_NAME, "type": "string"},
            marks=pytest.mark.skip_for_dbt_fusion,
        ),
        pytest.param(
            "python",
            {"code_macro": "non_existing_macro"},
            marks=pytest.mark.skip_for_dbt_fusion,
        ),
    ],
    ids=["volume_threshold", "exposure_schema", "json_schema", "python"],
)
def test_elementary_tests_when_disabled(
    test_id: str, dbt_project: DbtProject, test_name: str, test_args: dict
):
    """Elementary tests do nothing when the package is disabled, so they should pass."""
    data = [{COLUMN_NAME: "hello"}]
    test_result = dbt_project.test(
        test_id,
        f"elementary.{test_name}",
        test_args,
        data=data,
        elementary_enabled=False,
    )
    assert test_result["status"] == "pass"
