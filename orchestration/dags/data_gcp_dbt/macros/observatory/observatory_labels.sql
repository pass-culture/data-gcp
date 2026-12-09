{#
    French labels shown on the observatory site pages. Codes stay our
    identifiers (offer_category_id, partner_type, collective_offer_format); the
    site displays the label. An unknown code falls back to the code itself, so
    a new value shows up instead of breaking the files.
#}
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

{#
    « dans le Rhône », « en Auvergne-Rhône-Alpes »: the phrase used in the
    sentences of a page, by territory code (see exp_observatory__territory).
#}
{% macro observatory_label_in() %}
    {{
        return(
            {
                "FR": "en France",
                "COM": "dans les collectivités d’outre-mer",
                "R11": "en Île-de-France",
                "R24": "en Centre-Val de Loire",
                "R27": "en Bourgogne-Franche-Comté",
                "R28": "en Normandie",
                "R32": "dans les Hauts-de-France",
                "R44": "dans le Grand Est",
                "R52": "dans les Pays de la Loire",
                "R53": "en Bretagne",
                "R75": "en Nouvelle-Aquitaine",
                "R76": "en Occitanie",
                "R84": "en Auvergne-Rhône-Alpes",
                "R93": "en Provence-Alpes-Côte d’Azur",
                "R94": "en Corse",
                "R01": "en Guadeloupe",
                "R02": "en Martinique",
                "R03": "en Guyane",
                "R04": "à La Réunion",
                "R06": "à Mayotte",
                "D01": "dans l’Ain",
                "D02": "dans l’Aisne",
                "D03": "dans l’Allier",
                "D04": "dans les Alpes-de-Haute-Provence",
                "D05": "dans les Hautes-Alpes",
                "D06": "dans les Alpes-Maritimes",
                "D07": "en Ardèche",
                "D08": "dans les Ardennes",
                "D09": "en Ariège",
                "D10": "dans l’Aube",
                "D11": "dans l’Aude",
                "D12": "en Aveyron",
                "D13": "dans les Bouches-du-Rhône",
                "D14": "dans le Calvados",
                "D15": "dans le Cantal",
                "D16": "en Charente",
                "D17": "en Charente-Maritime",
                "D18": "dans le Cher",
                "D19": "en Corrèze",
                "D2A": "en Corse-du-Sud",
                "D2B": "en Haute-Corse",
                "D21": "en Côte-d’Or",
                "D22": "dans les Côtes-d’Armor",
                "D23": "dans la Creuse",
                "D24": "en Dordogne",
                "D25": "dans le Doubs",
                "D26": "dans la Drôme",
                "D27": "dans l’Eure",
                "D28": "en Eure-et-Loir",
                "D29": "dans le Finistère",
                "D30": "dans le Gard",
                "D31": "en Haute-Garonne",
                "D32": "dans le Gers",
                "D33": "en Gironde",
                "D34": "dans l’Hérault",
                "D35": "en Ille-et-Vilaine",
                "D36": "dans l’Indre",
                "D37": "en Indre-et-Loire",
                "D38": "en Isère",
                "D39": "dans le Jura",
                "D40": "dans les Landes",
                "D41": "en Loir-et-Cher",
                "D42": "dans la Loire",
                "D43": "en Haute-Loire",
                "D44": "en Loire-Atlantique",
                "D45": "dans le Loiret",
                "D46": "dans le Lot",
                "D47": "en Lot-et-Garonne",
                "D48": "en Lozère",
                "D49": "en Maine-et-Loire",
                "D50": "dans la Manche",
                "D51": "dans la Marne",
                "D52": "en Haute-Marne",
                "D53": "en Mayenne",
                "D54": "en Meurthe-et-Moselle",
                "D55": "dans la Meuse",
                "D56": "dans le Morbihan",
                "D57": "en Moselle",
                "D58": "dans la Nièvre",
                "D59": "dans le Nord",
                "D60": "dans l’Oise",
                "D61": "dans l’Orne",
                "D62": "dans le Pas-de-Calais",
                "D63": "dans le Puy-de-Dôme",
                "D64": "dans les Pyrénées-Atlantiques",
                "D65": "dans les Hautes-Pyrénées",
                "D66": "dans les Pyrénées-Orientales",
                "D67": "dans le Bas-Rhin",
                "D68": "dans le Haut-Rhin",
                "D69": "dans le Rhône",
                "D70": "en Haute-Saône",
                "D71": "en Saône-et-Loire",
                "D72": "dans la Sarthe",
                "D73": "en Savoie",
                "D74": "en Haute-Savoie",
                "D75": "à Paris",
                "D76": "en Seine-Maritime",
                "D77": "en Seine-et-Marne",
                "D78": "dans les Yvelines",
                "D79": "dans les Deux-Sèvres",
                "D80": "dans la Somme",
                "D81": "dans le Tarn",
                "D82": "en Tarn-et-Garonne",
                "D83": "dans le Var",
                "D84": "dans le Vaucluse",
                "D85": "en Vendée",
                "D86": "dans la Vienne",
                "D87": "en Haute-Vienne",
                "D88": "dans les Vosges",
                "D89": "dans l’Yonne",
                "D90": "dans le Territoire de Belfort",
                "D91": "dans l’Essonne",
                "D92": "dans les Hauts-de-Seine",
                "D93": "en Seine-Saint-Denis",
                "D94": "dans le Val-de-Marne",
                "D95": "dans le Val-d’Oise",
            }
        )
    }}
{% endmacro %}
