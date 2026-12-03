{% materialization view, adapter='postgres' %}{{ return(dbt_otterstax.otterstax_view_materialization()) }}{% endmaterialization %}
{% materialization table, adapter='postgres' %}{{ return(dbt_otterstax.otterstax_table_materialization()) }}{% endmaterialization %}
{% materialization incremental, adapter='postgres' %}{{ return(dbt_otterstax.otterstax_incremental_materialization()) }}{% endmaterialization %}
