select offer_category_id, offer_category_label
from
    unnest(
        [
            struct(
                "LIVRE" as offer_category_id, "Livre, lecture" as offer_category_label
            ),
            struct("CINEMA" as offer_category_id, "Cinéma" as offer_category_label),
            struct(
                "MUSIQUE_LIVE" as offer_category_id,
                "Concert, festival" as offer_category_label
            ),
            struct(
                "MUSIQUE_ENREGISTREE" as offer_category_id,
                "CD, vinyles" as offer_category_label
            ),
            struct(
                "SPECTACLE" as offer_category_id,
                "Spectacle vivant" as offer_category_label
            ),
            struct(
                "MUSEE" as offer_category_id,
                "Musée, patrimoine" as offer_category_label
            ),
            struct(
                "PRATIQUE_ART" as offer_category_id,
                "Pratique artistique" as offer_category_label
            ),
            struct(
                "INSTRUMENT" as offer_category_id, "Instrument" as offer_category_label
            ),
            struct(
                "BEAUX_ARTS" as offer_category_id, "Beaux-arts" as offer_category_label
            ),
            struct(
                "CARTE_JEUNES" as offer_category_id,
                "Carte jeunes" as offer_category_label
            ),
            struct(
                "CONFERENCE" as offer_category_id,
                "Conférence, rencontre" as offer_category_label
            ),
            struct("FILM" as offer_category_id, "Film, VOD" as offer_category_label),
            struct("JEU" as offer_category_id, "Jeu" as offer_category_label),
            struct(
                "MEDIA" as offer_category_id, "Presse, médias" as offer_category_label
            ),
            struct(
                "TECHNIQUE" as offer_category_id, "Technique" as offer_category_label
            )
        ]
    )
