{% macro list_tsql_relations_by_name(identifier, database=none, schema=none) %}
    {% if database is none or schema is none %}
        {% set database, schema = elementary.get_package_database_and_schema() %}
    {% endif %}
    {% set query %}
        select s.name as schema_name, o.name as relation_name, o.type as relation_type
        from [{{ database }}].sys.objects o
        join [{{ database }}].sys.schemas s on o.schema_id = s.schema_id
        where o.type in ('U', 'V')
            and s.name = '{{ schema }}'
            and lower(o.name) like lower('{{ identifier }}%')
    {% endset %}
    {% set relations = [] %}
    {% for row in elementary.run_query(query).rows %}
        {% do relations.append(
            {"schema": row[0], "name": row[1], "type": row[2] | trim}
        ) %}
    {% endfor %}
    {% do return(relations) %}
{% endmacro %}

{% macro count_tsql_store_failures_rows(identifier) %}
    {% set query %}
        select s.name
        from sys.objects o
        join sys.schemas s on o.schema_id = s.schema_id
        where o.name = '{{ identifier }}' and o.type in ('U', 'V')
    {% endset %}
    {% set schemas = elementary.run_query(query).columns[0].values() | list %}
    {% if schemas | length != 1 %}
        {% do return({"found": schemas | length, "row_count": none}) %}
    {% endif %}
    {% set count_query %}
        select count(*) from [{{ schemas[0] }}].[{{ identifier }}]
    {% endset %}
    {% do return(
        {"found": 1, "row_count": elementary.run_query(count_query).rows[0][0]}
    ) %}
{% endmacro %}
