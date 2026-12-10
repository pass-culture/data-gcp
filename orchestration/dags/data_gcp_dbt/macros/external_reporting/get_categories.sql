{% macro get_categories() %}
    {#
        Offer categories for diversity and finance reporting.
        Returns: Array of objects with 'name' (category ID), 'value_expr' (column suffix)
        and 'public_label' (label of the public exports, exp_base__label_offer_category) keys.

        Note: Standardized on 'value_expr' key for consistency across all uses.
    #}
    {% set categories = [
        {
            "name": "LIVRE",
            "value_expr": "livre",
            "public_label": "Livre, lecture",
        },
        {"name": "CINEMA", "value_expr": "cinema", "public_label": "Cinéma"},
        {
            "name": "MUSIQUE_LIVE",
            "value_expr": "concert",
            "public_label": "Concert, festival",
        },
        {
            "name": "SPECTACLE",
            "value_expr": "spectacle_vivant",
            "public_label": "Spectacle vivant",
        },
        {
            "name": "MUSEE",
            "value_expr": "musee",
            "public_label": "Musée, patrimoine",
        },
        {
            "name": "PRATIQUE_ART",
            "value_expr": "pratique_artistique",
            "public_label": "Pratique artistique",
        },
        {
            "name": "INSTRUMENT",
            "value_expr": "instrument",
            "public_label": "Instrument",
        },
        {
            "name": "BEAUX_ARTS",
            "value_expr": "beaux_arts",
            "public_label": "Beaux-arts",
        },
        {
            "name": "CARTE_JEUNES",
            "value_expr": "cartes_jeunes",
            "public_label": "Carte jeunes",
        },
        {
            "name": "CONFERENCE",
            "value_expr": "conference",
            "public_label": "Conférence, rencontre",
        },
        {"name": "FILM", "value_expr": "film", "public_label": "Film, VOD"},
        {"name": "JEU", "value_expr": "jeu", "public_label": "Jeu"},
        {
            "name": "MUSIQUE_ENREGISTREE",
            "value_expr": "musique_enregistree",
            "public_label": "CD, vinyles",
        },
        {
            "name": "MEDIA",
            "value_expr": "media",
            "public_label": "Presse, médias",
        },
        {
            "name": "TECHNIQUE",
            "value_expr": "technique",
            "public_label": "Technique",
        },
    ] %}
    {{ return(categories) }}
{% endmacro %}
