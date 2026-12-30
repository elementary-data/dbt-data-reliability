{% materialization test, default %}
    {% if var("enable_elementary_test_materialization", false) %}
        {% if var("simulate_test_node_without_compiled_code", false) %}
            {% set simulated_model = dict(model) %}
            {% do simulated_model.pop("compiled_code", none) %}
            {% do simulated_model.pop("compiled_sql", none) %}
            {% do context.update({"model": simulated_model}) %}
        {% endif %}
        {% do return(elementary.materialization_test_default()) %}
    {% else %} {% do return(dbt.materialization_test_default()) %}
    {% endif %}
{% endmaterialization %}

{% materialization test, adapter = "snowflake" %}
    {% if var("enable_elementary_test_materialization", false) %}
        {% do return(elementary.materialization_test_snowflake()) %}
    {% else %}
        {% if dbt.materialization_test_snowflake %}
            {% do return(dbt.materialization_test_snowflake()) %}
        {% else %} {% do return(dbt.materialization_test_default()) %}
        {% endif %}
    {% endif %}
{% endmaterialization %}
