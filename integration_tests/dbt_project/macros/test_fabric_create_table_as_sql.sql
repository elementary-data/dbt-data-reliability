{% macro test_fabric_create_table_as_sql() %}
    {% set relation = api.Relation.create(
        database=target.database,
        schema=target.schema,
        identifier="edr_ctas_render_only",
        type="table",
    ) %}

    {# Rendering only - none of these statements are executed. #}
    {% set query = "with c as (select 1 as id) select id from c" %}
    {% do return(
        {
            "temporary": elementary.edr_get_create_table_as_sql(
                true, relation, query
            ),
            "permanent": elementary.edr_get_create_table_as_sql(
                false, relation, query
            ),
        }
    ) %}
{% endmacro %}
