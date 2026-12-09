{# Unknown codes fall back to the code itself. #}
{% macro observatory_label_case(column, mapping) %}
    case
        {{ column }}
        {% for code, label in mapping.items() %}
            when '{{ code }}' then '{{ label }}'
        {% endfor %}
        else {{ column }}
    end
{% endmacro %}

{% macro observatory_category_label(column) %}
    {{
        observatory_label_case(
            column,
            {
                "LIVRE": "Livre, lecture",
                "CINEMA": "Cinéma",
                "MUSIQUE_LIVE": "Concert, festival",
                "MUSIQUE_ENREGISTREE": "CD, vinyles",
                "SPECTACLE": "Spectacle vivant",
                "MUSEE": "Musée, patrimoine",
                "PRATIQUE_ART": "Pratique artistique",
                "INSTRUMENT": "Instrument",
                "BEAUX_ARTS": "Beaux-arts",
                "CARTE_JEUNES": "Carte jeunes",
                "CONFERENCE": "Conférence, rencontre",
                "FILM": "Film, VOD",
                "JEU": "Jeu",
                "MEDIA": "Presse, médias",
                "TECHNIQUE": "Technique",
            },
        )
    }}
{% endmacro %}

{% macro observatory_partner_type_label(column) %}
    {{
        observatory_label_case(
            column,
            {
                "spectacle_vivant": "Spectacle vivant",
                "autre": "Autre",
                "librairies": "Librairie",
                "pratique_art": "Pratique artistique",
                "arts_visuels_plastiques_galeries": "Arts visuels, galerie",
                "cinemas": "Cinéma",
                "patrimoine_tourisme": "Patrimoine, tourisme",
                "musique_live": "Musique live",
                "musee": "Musée",
                "festival": "Festival",
                "centre_culturel": "Centre culturel",
                "culture_scientifique": "Culture scientifique",
                "bibliotheques_ou_mediatheques": "Bibliothèque, médiathèque",
                "musique_instrument": "Instruments de musique",
                "magasins_arts_creatifs": "Arts créatifs",
                "offre_numerique": "Offre numérique",
                "musique_disquaire": "Disquaire",
                "jeux_videos": "Jeux vidéo",
            },
        )
    }}
{% endmacro %}

{% macro observatory_format_label(column) %}
    {{
        observatory_label_case(
            column,
            {
                "REPRESENTATION": "Représentation",
                "PROJECTION_AUDIOVISUELLE": "Projection audiovisuelle",
                "ATELIER_DE_PRATIQUE": "Atelier de pratique",
                "VISITE_GUIDEE": "Visite guidée",
                "CONFERENCE_RENCONTRE": "Conférence, rencontre",
                "VISITE_LIBRE": "Visite libre",
                "CONCERT": "Concert",
                "FESTIVAL_SALON_CONGRES": "Festival, salon, congrès",
            },
        )
    }}
{% endmacro %}
