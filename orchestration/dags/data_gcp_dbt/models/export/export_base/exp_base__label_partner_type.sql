select partner_type, partner_type_label
from
    unnest(
        [
            struct(
                "spectacle_vivant" as partner_type,
                "Spectacle vivant" as partner_type_label
            ),
            struct("autre" as partner_type, "Autre" as partner_type_label),
            struct("librairies" as partner_type, "Librairie" as partner_type_label),
            struct(
                "pratique_art" as partner_type,
                "Pratique artistique" as partner_type_label
            ),
            struct(
                "arts_visuels_plastiques_galeries" as partner_type,
                "Arts visuels, galerie" as partner_type_label
            ),
            struct("cinemas" as partner_type, "Cinéma" as partner_type_label),
            struct(
                "patrimoine_tourisme" as partner_type,
                "Patrimoine, tourisme" as partner_type_label
            ),
            struct(
                "musique_live" as partner_type, "Musique live" as partner_type_label
            ),
            struct("musee" as partner_type, "Musée" as partner_type_label),
            struct("festival" as partner_type, "Festival" as partner_type_label),
            struct(
                "centre_culturel" as partner_type,
                "Centre culturel" as partner_type_label
            ),
            struct(
                "culture_scientifique" as partner_type,
                "Culture scientifique" as partner_type_label
            ),
            struct(
                "bibliotheques_ou_mediatheques" as partner_type,
                "Bibliothèque, médiathèque" as partner_type_label
            ),
            struct(
                "musique_instrument" as partner_type,
                "Instruments de musique" as partner_type_label
            ),
            struct(
                "magasins_arts_creatifs" as partner_type,
                "Arts créatifs" as partner_type_label
            ),
            struct(
                "offre_numerique" as partner_type,
                "Offre numérique" as partner_type_label
            ),
            struct(
                "musique_disquaire" as partner_type, "Disquaire" as partner_type_label
            ),
            struct("jeux_videos" as partner_type, "Jeux vidéo" as partner_type_label)
        ]
    )
