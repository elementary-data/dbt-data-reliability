{#
  Stands in for the LLM call, so that the AI validation tests are deterministic and free.
  dbt looks for dispatched macros in the root project first, so this one is used for every adapter.
  The "reply" of the model is whatever the validated table has in its llm_reply column. CSV seeds
  can't tell NULL from an empty string, so both are spelled out.
#}
{% macro default__generate_ai_data_validation_sql(
    model, column_name, prompt_template, llm_model_name
) %}
    with
        ai_data_validation_results as (
            select
                case
                    when llm_reply = '<null>'
                    then null
                    when llm_reply = '<empty>'
                    then ''
                    else llm_reply
                end as result
            from {{ model }}
        )

    select *
    from ai_data_validation_results
    where {{ elementary.ai_reply_is_not_true("result") }}
{% endmacro %}

{# Returns the SQL that the package generates for a specific adapter, regardless of the target. #}
{% macro render_ai_data_validation_sql(
    adapter_type, model, column_name, prompt_template
) %}
    {% do return(
        elementary[adapter_type ~ "__generate_ai_data_validation_sql"](
            model, column_name, prompt_template, none
        )
    ) %}
{% endmacro %}
