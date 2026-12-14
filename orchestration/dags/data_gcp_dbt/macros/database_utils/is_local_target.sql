{#
    True for the personal (local) targets:
      - local     : old infra (passculture-data-ehp)
      - local_tst : new infra (pc-data-tst)
#}
{% macro is_local_target() -%}
    {{ return(target.name in ["local", "local_tst"]) }}
{%- endmacro %}
