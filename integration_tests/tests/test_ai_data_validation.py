import json
from typing import Any, Dict, List

import pytest
from dbt_project import DbtProject

COLUMN_NAME = "review"
EXPECTATION = "the review is polite"

# The tests never call an LLM. The generate_ai_data_validation_sql macro in the test project
# replaces the call and replies with the content of the llm_reply column.
MET_REPLIES = [
    "true",
    "True",
    "TRUE.",
    " true ",
    "true\n",
    '"true"',
    "'true'",
    "`true`",
    "**True**",
    "True, the review is polite.",
]
NOT_MET_REPLIES = [
    # The model said that the expectation isn't met.
    "false",
    "False.",
    "**false**",
    "The answer is false.",
    # The model gave no answer.
    "<null>",
    "<empty>",
    "   ",
    # The answer can't be read.
    "I cannot determine whether this is true.",
    "I'm sorry, I can't help with that.",
    "yes",
    "1",
    # The answer contradicts itself, or negates "true".
    "true false",
    "true fa*lse",
    "false. On second thought, true.",
    "not true",
    "untrue",
]

DBT_TEST_NAMES = [
    "elementary.ai_data_validation",
    "elementary.unstructured_data_validation",
]
DBT_TEST_IDS = ["ai", "unstructured"]  # Short, to stay under Postgres 63-char limit

SUPPORTED_TARGETS = [
    "postgres",
    "duckdb",
    "snowflake",
    "bigquery",
    "databricks_catalog",
]


def _rows(replies: List[str]) -> List[Dict[str, Any]]:
    return [
        {COLUMN_NAME: f"review {i}", "llm_reply": reply}
        for i, reply in enumerate(replies)
    ]


@pytest.mark.only_on_targets(SUPPORTED_TARGETS)
@pytest.mark.parametrize("dbt_test_name", DBT_TEST_NAMES, ids=DBT_TEST_IDS)
def test_met_expectation_passes(
    test_id: str, dbt_project: DbtProject, dbt_test_name: str
):
    test_result = dbt_project.test(
        test_id,
        dbt_test_name,
        dict(expectation_prompt=EXPECTATION),
        test_column=COLUMN_NAME,
        data=_rows(MET_REPLIES),
    )
    assert test_result["status"] == "pass"


@pytest.mark.only_on_targets(SUPPORTED_TARGETS)
@pytest.mark.parametrize("dbt_test_name", DBT_TEST_NAMES, ids=DBT_TEST_IDS)
def test_replies_other_than_true_fail(
    test_id: str, dbt_project: DbtProject, dbt_test_name: str
):
    test_result = dbt_project.test(
        test_id,
        dbt_test_name,
        dict(expectation_prompt=EXPECTATION),
        test_column=COLUMN_NAME,
        data=_rows(MET_REPLIES + NOT_MET_REPLIES),
    )
    assert test_result["status"] == "fail"
    assert int(test_result["failures"]) == len(NOT_MET_REPLIES)


def _render(dbt_project: DbtProject, adapter_type: str, model: str, prompt: str) -> str:
    rendered = dbt_project.dbt_runner.run_operation(
        "elementary_tests.render_ai_data_validation_sql",
        macro_args={
            "adapter_type": adapter_type,
            "model": model,
            "column_name": COLUMN_NAME,
            "prompt_template": prompt,
        },
    )
    return json.loads(rendered[0])


@pytest.mark.only_on_targets(["postgres"])
@pytest.mark.parametrize(
    "adapter_type, replacements",
    [
        ("snowflake", {"snowflake.cortex.complete(": "concat_ws(' <- ', "}),
        (
            "databricks",
            {"ai_query(": "concat_ws(' <- ', ", "as string)": "as text)"},
        ),
    ],
)
def test_prompt_reaches_the_model_unchanged(
    dbt_project: DbtProject, adapter_type: str, replacements: Dict[str, str]
):
    """
    Runs the SQL of other adapters on Postgres with the LLM call replaced by one that echoes its
    arguments. The echo is never a "true" reply, so every prompt that was sent is returned.
    """
    prompt = "The customer's name isn't missing, \"N/A\" or a back\\slash: "
    sql = _render(
        dbt_project,
        adapter_type,
        f"(select 'a review' as {COLUMN_NAME} union all select null) reviews",
        prompt,
    )
    for llm_call, echo in replacements.items():
        assert llm_call in sql
        sql = sql.replace(llm_call, echo)

    results = [row["result"] for row in dbt_project.run_query(sql)]

    # One row only: there is nothing to validate in the NULL review, so it isn't sent.
    assert len(results) == 1
    assert results[0].split(" <- ", 1)[1] == f"{prompt}a review"


@pytest.mark.only_on_targets(["postgres"])
def test_bigquery_sql(dbt_project: DbtProject):
    """ML.GENERATE_TEXT can't be parsed by other warehouses, so only the text is checked."""
    sql = _render(dbt_project, "bigquery", "reviews", "The customer's name is set: ")
    normalized_sql = " ".join(sql.split())

    assert "'The customer''s name is set: '" in normalized_sql
    assert f"from reviews where {COLUMN_NAME} is not null" in normalized_sql
    assert "where ( result is null or " in normalized_sql
