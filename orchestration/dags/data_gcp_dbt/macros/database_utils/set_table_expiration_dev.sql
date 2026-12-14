{% macro set_table_expiration_dev() %}
    {% if is_local_target() and config.get("materialized") == "view" %}
        ALTER VIEW {{ this }}
        SET OPTIONS(expiration_timestamp = TIMESTAMP_SECONDS(UNIX_SECONDS(CURRENT_TIMESTAMP()) + 172800));
    {% elif is_local_target() %}
        ALTER TABLE {{ this }}
        SET OPTIONS(expiration_timestamp = TIMESTAMP_SECONDS(UNIX_SECONDS(CURRENT_TIMESTAMP()) + 172800));
    {% endif %}
{% endmacro %}
