{% macro get_collective_offer_formats() %}
    {#
        Formats of the collective offers.
        Returns: Array of objects with 'name' (format code) and 'public_label' (label of
        the public exports, exp_base__label_collective_offer_format) keys.
    #}
    {% set formats = [
        {"name": "REPRESENTATION", "public_label": "Représentation"},
        {
            "name": "PROJECTION_AUDIOVISUELLE",
            "public_label": "Projection audiovisuelle",
        },
        {
            "name": "ATELIER_DE_PRATIQUE",
            "public_label": "Atelier de pratique",
        },
        {"name": "VISITE_GUIDEE", "public_label": "Visite guidée"},
        {
            "name": "CONFERENCE_RENCONTRE",
            "public_label": "Conférence, rencontre",
        },
        {"name": "VISITE_LIBRE", "public_label": "Visite libre"},
        {"name": "CONCERT", "public_label": "Concert"},
        {
            "name": "FESTIVAL_SALON_CONGRES",
            "public_label": "Festival, salon, congrès",
        },
    ] %}
    {{ return(formats) }}
{% endmacro %}
