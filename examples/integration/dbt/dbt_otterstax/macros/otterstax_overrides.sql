{# OtterStax has no pg_tables / pg_views / pg_matviews: read the relation cache from information_schema. #}
{% macro postgres__list_relations_without_caching(schema_relation) %}
  {% call statement('list_relations_without_caching', fetch_result=True) -%}
    select '{{ schema_relation.database }}' as database, table_name as name, table_schema as schema,
           case when table_type = 'VIEW' then 'view' else 'table' end as type
    from information_schema.tables
    where table_schema = '{{ schema_relation.schema | lower }}'
  {% endcall %}
  {{ return(load_result('list_relations_without_caching').table) }}
{% endmacro %}

{# View-dependency links (pg_depend / pg_rewrite / regclass): none known to OtterStax; dbt only uses them for its cache. #}
{% macro postgres__get_relations() -%}
  {%- call statement('relations', fetch_result=True) -%}
    select table_schema as referenced_schema, table_name as referenced_name,
           table_schema as dependent_schema, table_name as dependent_name
    from information_schema.tables where table_name = '' and table_name <> ''
  {%- endcall -%}
  {{ return(load_result('relations').table) }}
{% endmacro %}

{# CREATE TABLE AS is not supported yet (#675): create the table from the engine's own typing of the
   query (a scratch view, read back through information_schema.columns), then answer the INSERT ... SELECT
   that the caller runs as its one statement. OtterStax takes one statement per query. #}
{% macro postgres__create_table_as(temporary, relation, sql) -%}
  {%- set shape = api.Relation.create(database=target.database, schema=target.schema,
                                      identifier=relation.identifier ~ '__otx_shape', type='view') -%}
  {%- set existing = load_cached_relation(this) if temporary else none -%}
  {% if existing is not none %}
    {#- an incremental pass: the new rows have the target's columns (a view body cannot hold the
        is_incremental() sub-query). The temp table is the target's, so on_schema_change cannot be
        honoured until Stage 2 types the query without a view. -#}
    {% if config.get('on_schema_change', 'ignore') != 'ignore' %}
      {{ exceptions.raise_compiler_error("OtterStax (dbt_otterstax Stage 1): on_schema_change='" ~ config.get('on_schema_change') ~ "' is not supported; use 'ignore' or --full-refresh") }}
    {% endif %}
    {%- set columns = adapter.get_columns_in_relation(existing) -%}
  {% else %}
    {% do run_query('drop view if exists ' ~ shape ~ ' cascade') %}
    {% do run_query('create view ' ~ shape ~ ' as (' ~ sql ~ ')') %}
    {%- set columns = adapter.get_columns_in_relation(shape) -%}
    {% do run_query('drop view ' ~ shape) %}
  {% endif %}
  {% set ddl %}
    create {% if temporary %}temporary {% endif %}table {{ relation }} (
      {%- for c in columns %}{{ adapter.quote(c.name) }} {{ c.data_type }}{{ ", " if not loop.last }}{% endfor -%}
    )
  {% endset %}
  {% do run_query(ddl) %}
  {%- set names = columns | map(attribute='name') | map('lower') | list -%}
  {%- set quoted = [] -%}
  {%- for n in names %}{% do quoted.append(adapter.quote(n)) %}{% endfor -%}
  insert into {{ relation }} ({{ quoted | join(', ') }})
  select {{ quoted | join(', ') }} from ( {{ sql }} ) as __otx_src
{%- endmacro %}

{# delete+insert: dbt renders "delete ...; insert ..." as ONE query; OtterStax takes one statement per query. #}
{% macro otx_delete_matching(target, source, unique_key, incremental_predicates) %}
  {%- set keys = [unique_key] if unique_key is string else unique_key -%}
  {% set del %}
    delete from {{ target }} using {{ source }} where
    {%- for k in keys %} {{ target }}.{{ adapter.quote(k) }} = {{ source }}.{{ adapter.quote(k) }}{{ " and" if not loop.last }}{% endfor %}
    {%- for p in (incremental_predicates or []) %} and {{ p }}{% endfor %}
  {% endset %}
  {% do run_query(del) %}
{% endmacro %}

{% macro postgres__get_incremental_delete_insert_sql(arg_dict) %}
  {%- set target = arg_dict["target_relation"] -%}
  {%- set source = arg_dict["temp_relation"] -%}
  {%- set cols = get_quoted_csv(arg_dict["dest_columns"] | map(attribute="name")) -%}
  {% if arg_dict["unique_key"] %}
    {% do dbt_otterstax.otx_delete_matching(target, source, arg_dict["unique_key"], arg_dict["incremental_predicates"]) %}
  {% endif %}
  insert into {{ target }} ({{ cols }}) select {{ cols }} from {{ source }}
{% endmacro %}

{# merge: OtterStax has no MERGE. dbt's default merge (every column updated, the rest inserted) ends in the
   same rows as delete+insert on the unique key; a partial update cannot be expressed, so it is refused. #}
{% macro postgres__get_incremental_merge_sql(arg_dict) %}
  {% if config.get('merge_update_columns') or config.get('merge_exclude_columns') %}
    {{ exceptions.raise_compiler_error("OtterStax has no MERGE: merge_update_columns / merge_exclude_columns are not supported; use delete+insert") }}
  {% endif %}
  {% if not arg_dict["unique_key"] %}
    {{ exceptions.raise_compiler_error("incremental_strategy 'merge' needs a unique_key on OtterStax") }}
  {% endif %}
  {{ return(dbt_otterstax.postgres__get_incremental_delete_insert_sql(arg_dict)) }}
{% endmacro %}

{# A comparison over an aggregate in the SELECT list ("count(*) != 0 as should_warn") fails in the engine
   ("unrecognized state in validate_schema"); the same test as CASE WHEN. #}
{% macro postgres__get_test_sql(main_sql, fail_calc, warn_if, error_if, limit) -%}
    select
      {{ fail_calc }} as failures,
      case when {{ fail_calc }} {{ warn_if }} then true else false end as should_warn,
      case when {{ fail_calc }} {{ error_if }} then true else false end as should_error
    from (
      {{ main_sql }}
      {{ "limit " ~ limit if limit != none }}
    ) dbt_internal_test
{%- endmacro %}

{# TRUNCATE is not supported: a seed reload deletes the rows instead. #}
{% macro postgres__truncate_relation(relation) -%}
  {% call statement('truncate_relation') -%}
    delete from {{ relation }}
  {%- endcall %}
{%- endmacro %}
