"""Renders fabric__edr_get_create_table_as_sql and checks it is a single CTAS without a helper view."""

import json

import pytest
from dbt_project import DbtProject


def _normalize(sql: str) -> str:
    return " ".join(sql.split()).lower()


@pytest.mark.only_on_targets(["fabric"])
def test_fabric_create_table_as_sql(dbt_project: DbtProject):
    result = dbt_project.dbt_runner.run_operation(
        "elementary_tests.test_fabric_create_table_as_sql",
    )
    assert result, "run_operation returned no output"
    cases = {key: _normalize(sql) for key, sql in json.loads(result[0]).items()}

    for sql in cases.values():
        assert sql.startswith("create table ")
        assert " as with c as (select 1 as id) select id from c" in sql
        assert "__dbt_tmp_vw" not in sql
        assert "create view" not in sql
