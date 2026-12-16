{% macro get_run_result_dict(run_result) %}
    {% set major, minor, revision = dbt_version.split(".") %}
    {% set major = major | int %}
    {% set minor = minor | int %}
    {% if major < 1 or major == 1 and minor < 8 %}
        {% set run_result_dict = elementary.dbt_object_to_dict(run_result) %}
    {% else %}
        {# There's a bug in dbt 1.8 which causes run_result.to_dict to fail on an exception #}
        {% set timing_dicts = [] %}
        {% if run_result.timing %}
            {% for item in run_result.timing %}
                {% do timing_dicts.append(elementary.dbt_object_to_dict(item)) %}
            {% endfor %}
        {% endif %}

        {% set run_result_dict = {
            "status": run_result.status,
            "message": run_result.message,
            "adapter_response": run_result.adapter_response,
            "failures": run_result.failures,
            "execution_time": run_result.execution_time,
            "timing": timing_dicts,
            "node": (
                elementary.dbt_object_to_dict(run_result.node)
                if run_result.node
                else None
            ),
            "thread_id": run_result.thread_id,
            "compiled_code": (
                run_result.compiled_code
                if run_result.compiled_code is defined
                else None
            ),
        } %}
    {% endif %}

    {% set node_dict = run_result_dict.get("node") or {} %}
    {% do run_result_dict.update(
        {
            "compiled_code": run_result_dict.get("compiled_code")
            or node_dict.get("compiled_code")
            or node_dict.get("compiled_sql")
        }
    ) %}
    {% do return(run_result_dict) %}
{% endmacro %}
