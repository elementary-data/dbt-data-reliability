"""Helper relations created by the T-SQL test materialization must not outlive the run."""

import pytest
from dbt_project import DbtProject

COLUMN_NAME = "some_column"
DUPLICATE_COUNT = 5


def _duplicates():
    return [{COLUMN_NAME: 1} for _ in range(DUPLICATE_COUNT)] + [{COLUMN_NAME: 2}]


def _elementary_relations(dbt_project: DbtProject, identifier: str):
    # Exact name or a timestamped copy of it; "_" is a LIKE wildcard in T-SQL
    pattern = identifier.replace("_", "[_]") + "[_][_]tmp[_]%"
    query = f"""
        select o.name
        from sys.objects o
        where o.type in ('U', 'V')
            and o.schema_id = (
                select schema_id from sys.objects
                where object_id = object_id('{{{{ ref("elementary_test_results") }}}}')
            )
            and (o.name = '{identifier}' or o.name like '{pattern}')
    """
    return [row["name"] for row in dbt_project.run_query(query)]


def _store_failures_row_count(dbt_project: DbtProject, identifier: str):
    schemas = dbt_project.run_query(
        "select schema_name(schema_id) as schema_name from sys.objects "
        f"where name = '{identifier}' and type in ('U', 'V')"
    )
    assert len(schemas) == 1, f"expected one store_failures relation, got {schemas}"
    query = f"select count(*) as n from [{schemas[0]['schema_name']}].[{identifier}]"
    return dbt_project.run_query(query)[0]["n"]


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
    # unique counts failed rows with sum(n_records), which reads the helper relation
    assert test_result["failed_row_count"] == DUPLICATE_COUNT
    assert _elementary_relations(dbt_project, test_id) == []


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
    assert _elementary_relations(dbt_project, alias) == []
    assert _store_failures_row_count(dbt_project, alias) == 1
