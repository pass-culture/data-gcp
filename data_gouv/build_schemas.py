"""Build the Table Schema (https://specs.frictionlessdata.io/table-schema/) files of
the passe Culture datasets published on data.gouv.fr.

Field definitions are written in French for data.gouv.fr users; column names are
the ones of the dbt models `exp_data_gouv__<resource>`. A published version is
immutable: bump the "version" of the resource and regenerate when it changes, then
reference the new URL on data.gouv.fr.

The schemas are the list of what is published: `export_csv.py` and `publish.py`
read the resources and the columns from the latest version of each schema.

    python -I data_gouv/build_schemas.py
"""

import json
from pathlib import Path

DEFAULT_VERSION = "1.0.0"
# totals owned by INSEE and ADAGE, only used to compute rates: never published
PRIVATE_COLUMNS = ("total_population", "total_eligible_students")
SCHEMAS_DIR = Path(__file__).parent / "schemas"
REPO_URL = "https://github.com/pass-culture/data-gcp"
RAW_URL = (
    "https://raw.githubusercontent.com/pass-culture/data-gcp/master/data_gouv/schemas"
)
DOCS_URL = "https://pass-culture.github.io/data-gcp"

PERTURBATION = (
    "Effectif protégé par la méthode des clés aléatoires (Cell Key Method, "
    "utilisée par l'INSEE et recommandée par Eurostat) : une valeur publiée "
    "vaut 0 ou au moins 5, et les petits effectifs sont légèrement bruités (±5 au "
    "maximum). Additionner plusieurs lignes (département, région, trimestre, "
    "année) avant de calculer un taux : le bruit se compense à l'agrégation."
)

MICRO_DENSITY = [
    "Grands centres urbains",
    "Centres urbains intermédiaires",
    "Ceintures urbaines",
    "Petites villes",
    "Bourgs ruraux",
    "Rural à habitat dispersé",
    "Rural à habitat très dispersé",
    "non localisé",
]

OFFER_CATEGORIES = {
    "BEAUX_ARTS": "Beaux-arts",
    "CARTE_JEUNES": "Carte jeunes",
    "CINEMA": "Cinéma (séances, abonnements)",
    "CONFERENCE": "Conférences, rencontres",
    "FILM": "Films, vidéos (supports physiques, VOD)",
    "INSTRUMENT": "Instruments de musique",
    "JEU": "Jeux",
    "LIVRE": "Livres",
    "MEDIA": "Médias, presse",
    "MUSEE": "Musées, patrimoine, expositions, visites",
    "MUSIQUE_ENREGISTREE": "Musique enregistrée",
    "MUSIQUE_LIVE": "Musique live (concerts, festivals)",
    "PRATIQUE_ART": "Pratiques artistiques (cours, ateliers)",
    "SPECTACLE": "Spectacle vivant",
    "TECHNIQUE": "Catégorie technique (offres internes)",
}


def month_field(name, title, description):
    return {
        "name": name,
        "title": title,
        "description": description
        + " Date au format AAAA-MM-JJ, toujours le premier jour du mois. Seuls les "
        "mois terminés sont publiés.",
        "type": "date",
        "format": "%Y-%m-%d",
        "example": "2026-01-01",
        "constraints": {"required": True},
    }


GEO_FIELDS = [
    {
        "name": "region_code",
        "title": "Code région",
        "description": "Code INSEE (Code officiel géographique) de la région de "
        "l'adresse déclarée par le bénéficiaire à l'inscription. Vide pour les "
        "collectivités d'outre-mer (975, 977, 978, 986, 987, 988) et pour les "
        "bénéficiaires non localisés.",
        "type": "string",
        "example": "11",
        "constraints": {"required": False, "pattern": "^[0-9]{2}$"},
    },
    {
        "name": "region_name",
        "title": "Région",
        "description": "Nom de la région. « non localisé » lorsque l'adresse n'a pas "
        "pu être rattachée à une commune ; « Collectivités d'outre-mer » pour les "
        "collectivités d'outre-mer.",
        "type": "string",
        "example": "Île-de-France",
        "constraints": {"required": True},
    },
    {
        "name": "department_code",
        "title": "Code département",
        "description": "Code INSEE (Code officiel géographique) du département de "
        "l'adresse déclarée par le bénéficiaire à l'inscription (2A, 2B pour la "
        "Corse, 971 à 988 pour l'outre-mer). Vide pour les bénéficiaires non "
        "localisés.",
        "type": "string",
        "example": "75",
        "constraints": {
            "required": False,
            "pattern": "^([0-9]{2}|2A|2B|9[78][0-9])$",
        },
    },
    {
        "name": "department_name",
        "title": "Département",
        "description": "Nom du département. « non localisé » lorsque l'adresse n'a "
        "pas pu être rattachée à une commune.",
        "type": "string",
        "example": "Paris",
        "constraints": {"required": True},
    },
]


def geo_fields(subject, missing):
    """Geographic columns measured on another place than the beneficiary's address."""
    return [
        {
            **GEO_FIELDS[0],
            "description": "Code INSEE (Code officiel géographique) de la région "
            f"{subject}. Vide pour les collectivités d'outre-mer (975, 977, 978, "
            f"986, 987, 988){missing[0]}.",
        },
        {
            **GEO_FIELDS[1],
            "description": f"Nom de la région {subject}. « Collectivités "
            f"d'outre-mer » pour les collectivités d'outre-mer{missing[1]}.",
        },
        {
            **GEO_FIELDS[2],
            "description": "Code INSEE (Code officiel géographique) du département "
            f"{subject} (2A, 2B pour la Corse, 971 à 988 pour l'outre-mer)"
            f"{missing[2]}.",
        },
        {
            **GEO_FIELDS[3],
            "description": f"Nom du département {subject}{missing[1]}.",
        },
    ]


VENUE_GEO_FIELDS = geo_fields(
    "du partenaire culturel (adresse actuelle du lieu, appliquée à tout l'historique)",
    (
        " et pour les lieux non localisés",
        " ; « non localisé » si le lieu n'a pas pu être localisé",
        ". Vide pour les lieux non localisés",
    ),
)
SCHOOL_GEO_FIELDS = geo_fields(
    "de l'établissement scolaire",
    (
        " et pour les établissements dont le département est inconnu",
        " ; « non localisé » si le département de l'établissement est inconnu",
        ". Vide si le département de l'établissement est inconnu",
    ),
)

SCHOLAR_YEAR_FIELD = {
    "name": "scholar_year",
    "title": "Année scolaire",
    "description": "Année scolaire du mois, de septembre à août. Seules les années "
    "scolaires terminées sont publiées.",
    "type": "string",
    "example": "2025-2026",
    "constraints": {"required": True, "pattern": "^[0-9]{4}-[0-9]{4}$"},
}


QPV_DENSITY_FIELDS = [
    {
        "name": "is_in_qpv",
        "title": "Résident en QPV",
        "description": "Vrai si l'adresse déclarée par le bénéficiaire est située dans "
        "un quartier prioritaire de la politique de la ville (QPV). L'adresse peut "
        "différer du lieu de résidence effectif (domicile parental, études). Vide si "
        "l'adresse n'a pas pu être localisée.",
        "type": "boolean",
        "trueValues": ["true"],
        "falseValues": ["false"],
        "constraints": {"required": False},
    },
    {
        "name": "macro_density_label",
        "title": "Densité (2 niveaux)",
        "description": "Densité de la commune de l'adresse déclarée selon la grille "
        "communale de densité de l'INSEE : « urbain » (niveaux 1 à 4), « rural » "
        "(niveaux 5 à 7), « non localisé » si l'adresse n'a pas pu être rattachée à "
        "une commune.",
        "type": "string",
        "example": "rural",
        "constraints": {"required": False, "enum": ["urbain", "rural", "non localisé"]},
    },
    {
        "name": "micro_density_label",
        "title": "Densité (7 niveaux)",
        "description": "Niveau de la grille communale de densité de l'INSEE (7 "
        "niveaux) de la commune de l'adresse déclarée, « non localisé » si l'adresse "
        "n'a pas pu être rattachée à une commune.",
        "type": "string",
        "example": "Bourgs ruraux",
        "constraints": {"required": False, "enum": MICRO_DENSITY},
    },
]


def count_field(name, title, description, example):
    return {
        "name": name,
        "title": title,
        "description": f"{description} {PERTURBATION}",
        "type": "integer",
        "example": str(example),
        "constraints": {"required": True, "minimum": 0},
    }


def plain_field(name, title, description, example, kind="integer", required=True):
    """Figure that is not a count of people: published without perturbation."""
    return {
        "name": name,
        "title": title,
        "description": description,
        "type": kind,
        "example": str(example),
        "constraints": {"required": required, "minimum": 0},
    }


def code_field(name, title, intro, labels, example):
    return {
        "name": name,
        "title": title,
        "description": f"{intro} : "
        + " ; ".join(f"{k} = {v}" for k, v in labels.items())
        + ".",
        "type": "string",
        "example": example,
        "constraints": {"required": True, "enum": list(labels)},
    }


ACTIVE_PARTNER = (
    "réservable au moins un jour au cours des 365 jours se terminant à la fin du mois."
)


def partner_fields():
    """Active partners by channel, then partners ever activated."""
    channels = {
        "global": ("", "individuelle ou collective"),
        "collective": (
            " (offre collective)",
            "collective, avec ou sans offre individuelle",
        ),
        "dual_part": (
            " (offres individuelle et collective)",
            "individuelle et d'au moins une offre collective",
        ),
        "individual_only": (
            " (offre individuelle seulement)",
            "individuelle, sans offre collective",
        ),
        "collective_only": (
            " (offre collective seulement)",
            "collective, sans offre individuelle",
        ),
    }
    return [
        plain_field(
            f"total_active_partners_{channel}",
            f"Nombre de partenaires culturels actifs{title}",
            "Nombre de partenaires culturels (lieux) ayant eu au moins une offre "
            f"{offer}, {ACTIVE_PARTNER} Le total « global » est la somme de "
            "individual_only, collective_only et dual_part.",
            100,
        )
        for channel, (title, offer) in channels.items()
    ] + [
        plain_field(
            "total_cumulative_activated_partners_global",
            "Nombre cumulé de partenaires culturels activés",
            "Nombre de partenaires culturels (lieux) ayant eu au moins une offre "
            "individuelle ou collective réservable au moins un jour depuis le 10 juin "
            "2022 (début de l'historique des offres réservables). Cumul : ne pas "
            "additionner les mois.",
            150,
        )
    ]


def venue_booking_fields(measures):
    return [
        month_field("partition_month", "Mois", "Mois d'observation."),
        code_field(
            "territory_level",
            "Niveau géographique",
            "Niveau du territoire de la ligne. Lire chaque niveau sur ses propres "
            "lignes : additionner les départements ne donne ni la région ni la "
            "France, car les territoires sous secret manqueraient",
            {"DEP": "département", "REG": "région", "NAT": "France entière"},
            "DEP",
        ),
        {
            "name": "territory_code",
            "title": "Code du territoire",
            "description": "Code INSEE (Code officiel géographique) du département ou "
            "de la région ; « NAT » pour la France entière.",
            "type": "string",
            "example": "75",
            "constraints": {"required": True},
        },
        {
            "name": "territory_name",
            "title": "Territoire",
            "description": "Nom du territoire où se trouve le partenaire culturel.",
            "type": "string",
            "example": "Paris",
            "constraints": {"required": True},
        },
        {
            **GEO_FIELDS[0],
            "description": "Code INSEE de la région du territoire. Vide pour la France "
            "entière et pour les collectivités d'outre-mer.",
        },
        {
            "name": "is_statistic_secret",
            "title": "Secret statistique",
            "description": "Vrai si le territoire est sous secret des affaires : moins "
            "de trois partenaires culturels avec un chiffre d'affaires, un partenaire "
            "concentrant plus de 85 % du chiffre d'affaires, ou secret secondaire. Les "
            "chiffres sont alors vides sur tous les mois.",
            "type": "boolean",
            "trueValues": ["true"],
            "falseValues": ["false"],
            "constraints": {"required": True},
        },
        *measures,
    ]


SECRET = "Vide si is_statistic_secret est vrai."
SCHOOL_MONTH = month_field(
    "partition_month",
    "Mois",
    "Mois de création de la réservation. Une réservation créée avant le début de son "
    "année scolaire est comptée en septembre.",
)
SCHOOL_STOCK_MONTH = month_field(
    "partition_month",
    "Mois",
    "Mois d'observation : la situation est mesurée depuis le début de l'année scolaire "
    "jusqu'à la fin de ce mois. Ne pas additionner les mois ; le mois d'août donne le "
    "bilan de l'année scolaire.",
)
COLLECTIVE_BOOKING = (
    "réservations collectives confirmées, utilisées ou remboursées (hors préréservations "
    "et annulations)"
)

PARTNER_TYPES = {
    "cinemas": "Cinéma",
    "librairies": "Librairie",
    "spectacle_vivant": "Spectacle vivant",
    "musique_live": "Musique live",
    "musee": "Musée",
    "arts_visuels_plastiques_galeries": "Arts visuels, galerie",
    "autre": "Autre",
    "bibliotheques_ou_mediatheques": "Bibliothèque, médiathèque",
    "centre_culturel": "Centre culturel",
    "pratique_art": "Pratique artistique",
    "culture_scientifique": "Culture scientifique",
    "festival": "Festival",
    "jeux_videos": "Jeux vidéo",
    "magasins_arts_creatifs": "Arts créatifs",
    "musique_disquaire": "Disquaire",
    "musique_instrument": "Instruments de musique",
    "offre_numerique": "Offre numérique",
    "patrimoine_tourisme": "Patrimoine, tourisme",
}

COLLECTIVE_FORMATS = {
    "REPRESENTATION": "Représentation",
    "PROJECTION_AUDIOVISUELLE": "Projection audiovisuelle",
    "ATELIER_DE_PRATIQUE": "Atelier de pratique",
    "VISITE_GUIDEE": "Visite guidée",
    "CONFERENCE_RENCONTRE": "Conférence, rencontre",
    "VISITE_LIBRE": "Visite libre",
    "CONCERT": "Concert",
    "FESTIVAL_SALON_CONGRES": "Festival, salon, congrès",
}


def school_booking_split(what):
    """Collective bookings split by domain or format."""
    repeated = (
        f"Une réservation compte dans chaque {what} de son offre : ne pas additionner "
        f"les {what}s."
    )
    return [
        plain_field(
            "total_collective_bookings",
            "Nombre de réservations collectives",
            f"Nombre de {COLLECTIVE_BOOKING}, par mois de création. {repeated}",
            50,
        ),
    ]


RESOURCES = {
    "beneficiary": {
        "title": "Bénéficiaires du passe Culture par mois et territoire",
        "description": "Stock mensuel de bénéficiaires du volet individuel du passe "
        "Culture (jeunes ayant reçu un crédit individuel), et parmi eux des "
        "bénéficiaires actuels (crédit encore disponible), par territoire de "
        "résidence, âge, QPV et densité. Une ligne par mois et combinaison de "
        "dimensions.",
        "kpi_doc": "kpis/beneficiaries/",
        "fields": [
            month_field(
                "partition_month",
                "Mois",
                "Mois d'observation : le stock est mesuré à la fin de ce mois.",
            ),
            *GEO_FIELDS,
            {
                "name": "age_at_calculation",
                "title": "Âge",
                "description": "Âge révolu du bénéficiaire au premier jour du mois "
                "d'observation : un jeune ayant reçu son crédit à 15 ans au cours du "
                "mois apparaît donc à 14 ans. Un même jeune change de tranche d'âge "
                "au fil des mois, et le stock comprenant tous les bénéficiaires "
                "depuis 2019, les âges dépassent 21 ans. Vide si la date de "
                "naissance est inconnue ou incohérente avec l'historique des "
                "crédits.",
                "type": "integer",
                "example": "18",
                "constraints": {"required": False, "minimum": 14, "maximum": 30},
            },
            *QPV_DENSITY_FIELDS,
            count_field(
                "total_beneficiaries",
                "Nombre de bénéficiaires",
                "Nombre de jeunes ayant reçu au moins un crédit individuel du passe "
                "Culture à la fin du mois, que ce crédit soit encore disponible, "
                "entièrement dépensé ou expiré, et qu'ils aient ou non réservé. Les "
                "comptes supprimés sortent du stock. Les jeunes de 15-16 ans "
                "bénéficiant uniquement des offres gratuites (depuis mars 2025) ne "
                "sont pas comptés.",
                723065,
            ),
            count_field(
                "total_actual_beneficiaries",
                "Nombre de bénéficiaires actuels",
                "Nombre de bénéficiaires dont le crédit n'est ni expiré ni "
                "entièrement dépensé à la fin du mois (crédit encore disponible et "
                "âge limite d'utilisation non atteint), donc toujours nul à partir de 21 "
                "ans. Sous-ensemble de total_beneficiaries : il ne lui est jamais "
                "supérieur.",
                684122,
            ),
        ],
    },
    "beneficiary_coverage": {
        "title": "Bénéficiaires du passe Culture ayant atteint un âge sur 12 mois glissants",
        "description": "Nombre de bénéficiaires du passe Culture ayant atteint un âge "
        "donné (16 à 19 ans) au cours des 12 derniers mois, par département de "
        "résidence. C'est le numérateur du taux de couverture : divisé par la "
        "population de cet âge estimée par l'INSEE sur la même période et le même "
        "territoire, il donne la part des jeunes ayant bénéficié du passe Culture. "
        "La population INSEE n'est pas republiée ici ; le code de calcul est public.",
        "kpi_doc": "kpis/beneficiaries/beneficiary_coverage_rate/",
        "fields": [
            month_field(
                "partition_month",
                "Mois",
                "Dernier mois de la fenêtre glissante de 12 mois.",
            ),
            *GEO_FIELDS,
            {
                "name": "milestone_age",
                "title": "Âge atteint",
                "description": "Âge (en années révolues) atteint par les jeunes au "
                "cours de la fenêtre de 12 mois. Un âge atteint de N ans correspond "
                "au taux de couverture « N-1+ » : 19 ans correspond au taux de "
                "couverture 18+, c'est-à-dire aux jeunes ayant bénéficié du passe "
                "Culture avant leurs 19 ans.",
                "type": "integer",
                "example": "19",
                "constraints": {"required": True, "minimum": 16, "maximum": 19},
            },
            count_field(
                "total_beneficiaries_last_12_months",
                "Nombre de bénéficiaires ayant atteint l'âge sur 12 mois",
                "Nombre de bénéficiaires (jeunes ayant reçu au moins un crédit "
                "individuel) ayant atteint l'âge milestone_age au cours des 12 mois "
                "se terminant par partition_month. Chaque jeune n'atteint un âge "
                "qu'une fois et n'est donc compté qu'une fois.",
                737567,
            ),
        ],
    },
    "diversity": {
        "version": "2.0.0",
        "title": "Diversité des pratiques culturelles à l'expiration du crédit",
        "description": "Bénéficiaires dont le crédit passe Culture a expiré dans le "
        "mois, parmi eux ceux ayant réservé dans au moins 3 catégories d'offres "
        "distinctes, et montants des crédits octroyés et dépensés, par département "
        "de résidence. Seuls les bénéficiaires dont le dernier crédit est un crédit "
        "17-18 ans sont pris en compte.",
        "kpi_doc": "kpis/diversity/diversity_3plus_categories/",
        "fields": [
            month_field(
                "deposit_expiration_month",
                "Mois d'expiration du crédit",
                "Mois au cours duquel le crédit des bénéficiaires a expiré. "
                "Attention : depuis la réforme de mars 2025, la validité du crédit "
                "passe d'une durée de 2 ans à une date limite fixe (veille des 21 "
                "ans), ce qui crée un creux statistique d'avril 2025 à février 2026 "
                "(peu d'expirations, population non représentative).",
            ),
            *GEO_FIELDS,
            count_field(
                "total_expired_deposit_beneficiaries",
                "Nombre de bénéficiaires dont le crédit a expiré",
                "Nombre de bénéficiaires dont le crédit a expiré dans le mois. "
                "Dénominateur des parts de ce jeu de données.",
                61317,
            ),
            count_field(
                "total_3plus_category_booked_beneficiaries",
                "Nombre de bénéficiaires ayant réservé dans 3 catégories ou plus",
                "Parmi les bénéficiaires dont le crédit a expiré dans le mois, "
                "nombre de ceux ayant effectué des réservations validées dans au "
                "moins 3 catégories d'offres distinctes avant l'expiration (toutes "
                "les réservations faites avec leurs crédits de 15 à 20 ans). Jamais "
                "supérieur à total_expired_deposit_beneficiaries.",
                33806,
            ),
            count_field(
                "total_beneficiaries_with_amount",
                "Nombre de bénéficiaires pris en compte dans les montants",
                "Nombre de bénéficiaires dont le crédit a expiré dans le mois et pris en "
                "compte dans les montants. Dénominateur des montants moyens ; les "
                "groupes de moins de 5 jeunes en sont exclus.",
                60000,
            ),
            plain_field(
                "total_deposit_amount_at_expiration",
                "Montant des crédits octroyés (€)",
                "Somme en euros de tous les crédits reçus par les bénéficiaires comptés "
                "dans total_beneficiaries_with_amount. Vide si aucun montant ne peut être "
                "publié.",
                18000000,
                "number",
                required=False,
            ),
            plain_field(
                "total_actual_amount_spent_at_expiration",
                "Montant des crédits dépensés (€)",
                "Somme en euros des réservations non annulées faites avec ces crédits. "
                "Divisée par total_deposit_amount_at_expiration, elle donne la part de "
                "crédit dépensée. Vide si aucun montant ne peut être publié.",
                15000000.5,
                "number",
                required=False,
            ),
        ],
    },
    "diversity_by_category": {
        "version": "2.0.0",
        "title": "Catégories d'offres réservées à l'expiration du crédit",
        "description": "Pour chaque catégorie d'offre, nombre de bénéficiaires dont "
        "le crédit passe Culture a expiré dans le mois et ayant réservé au moins une "
        "offre de cette catégorie, par département de résidence. Le "
        "dénominateur est total_expired_deposit_beneficiaries du jeu « diversity » "
        "pour le même mois et le même département. Un "
        "même bénéficiaire pouvant réserver dans plusieurs catégories, la somme des "
        "parts dépasse 100 %.",
        "kpi_doc": "kpis/diversity/booking_share_by_category/",
        "fields": [
            month_field(
                "deposit_expiration_month",
                "Mois d'expiration du crédit",
                "Mois au cours duquel le crédit des bénéficiaires a expiré (voir le "
                "jeu « diversity » pour le creux statistique d'avril 2025 à "
                "février 2026).",
            ),
            *GEO_FIELDS,
            {
                "name": "offer_category_id",
                "title": "Catégorie d'offre",
                "description": "Catégorie de l'offre, renseignée par le partenaire "
                "culturel lors de la création de l'offre sur le portail passe "
                "Culture : "
                + " ; ".join(f"{k} = {v}" for k, v in OFFER_CATEGORIES.items())
                + ".",
                "type": "string",
                "example": "LIVRE",
                "constraints": {"required": True, "enum": list(OFFER_CATEGORIES)},
            },
            count_field(
                "total_category_booked_beneficiaries",
                "Nombre de bénéficiaires ayant réservé dans la catégorie",
                "Parmi les bénéficiaires dont le crédit a expiré dans le mois, "
                "nombre de ceux ayant effectué au moins une réservation validée dans "
                "la catégorie avant l'expiration. Jamais supérieur à "
                "total_expired_deposit_beneficiaries du même département dans le jeu "
                "« diversity ».",
                41000,
            ),
        ],
    },
    "beneficiary_booking": {
        "title": "Réservations individuelles par territoire de résidence et catégorie",
        "description": "Réservations individuelles utilisées par les bénéficiaires "
        "avec leur crédit, par mois d'utilisation, territoire de "
        "résidence et catégorie d'offre, depuis janvier 2022. "
        "Additionner les lignes pour obtenir une région, la France ou toutes les "
        "catégories. Les très petits effectifs sont laissés hors des sommes : une "
        "combinaison absente correspond à zéro ou à un très petit effectif.",
        "kpi_doc": "kpis/usage/individual_bookings_beneficiary_territory/",
        "fields": [
            month_field(
                "partition_month", "Mois", "Mois d'utilisation de la réservation."
            ),
            *GEO_FIELDS,
            code_field(
                "offer_category_id",
                "Catégorie d'offre",
                "Catégorie de l'offre, renseignée par le partenaire culturel lors de la "
                "création de l'offre",
                OFFER_CATEGORIES,
                "LIVRE",
            ),
            plain_field(
                "total_used_bookings",
                "Nombre de réservations utilisées",
                "Nombre de réservations individuelles utilisées dans le mois. Valeur non "
                "bruitée.",
                100,
            ),
        ],
    },
    "beneficiary_booking_by_isbn": {
        "title": "Livres les plus réservés par trimestre",
        "description": "Les 5 000 livres les plus réservés de chaque trimestre avec le "
        "crédit individuel du passe Culture, tous lieux de vente confondus, France "
        "entière, depuis janvier 2022. Une ligne par trimestre et ISBN (un peu plus de "
        "5 000 lignes en cas d'ex aequo au dernier rang). Les réservations sans ISBN "
        "valide ne sont pas prises en compte. Le total des réservations de livres est "
        "dans le jeu « beneficiary_booking » (catégorie LIVRE).",
        "kpi_doc": "kpis/usage/individual_bookings_beneficiary_territory/",
        "fields": [
            {
                "name": "partition_quarter",
                "title": "Trimestre",
                "description": "Trimestre d'utilisation de la réservation. Date au "
                "format AAAA-MM-JJ, toujours le premier jour du trimestre : 2026-04-01 "
                "correspond au deuxième trimestre 2026 (avril à juin). Seuls les "
                "trimestres terminés sont publiés.",
                "type": "date",
                "format": "%Y-%m-%d",
                "example": "2026-04-01",
                "constraints": {"required": True},
            },
            {
                "name": "booking_rank",
                "title": "Rang",
                "description": "Rang du livre dans le trimestre, par nombre de "
                "réservations utilisées décroissant (1 = le plus réservé). Les livres "
                "ayant le même nombre de réservations ont le même rang.",
                "type": "integer",
                "example": "1",
                "constraints": {"required": True, "minimum": 1, "maximum": 5000},
            },
            {
                "name": "isbn",
                "title": "ISBN",
                "description": "ISBN du livre : 13 chiffres, sans tiret, commençant par "
                "978 ou 979. À lire comme du texte et non comme un nombre. Chaque "
                "édition d'une œuvre a son propre ISBN.",
                "type": "string",
                "example": "9782070584628",
                "constraints": {
                    "required": True,
                    "pattern": "^(978[0-9]|979[1-9])[0-9]{9}$",
                },
            },
            {
                "name": "total_used_bookings",
                "title": "Nombre de réservations utilisées",
                "description": "Nombre de réservations individuelles du livre utilisées "
                "dans le trimestre. Valeur non bruitée.",
                "type": "integer",
                "example": "1500",
                "constraints": {"required": True, "minimum": 5},
            },
        ],
    },
    "cultural_partner_activity": {
        "title": "Partenaires culturels actifs et activés",
        "description": "Nombre de partenaires culturels (lieux) actifs sur 365 jours "
        "glissants et nombre cumulé de partenaires activés, par type d'offre "
        "(individuelle, collective) et département du lieu, depuis juin 2023 (premier "
        "mois disposant de 365 jours d'historique). Un département sans partenaire "
        "activé n'a pas de ligne.",
        "kpi_doc": "kpis/partners/active_cultural_partners/",
        "fields": [
            month_field(
                "partition_month",
                "Mois",
                "Mois d'observation : la situation est mesurée à la fin du mois. Ne pas "
                "additionner les mois.",
            ),
            *VENUE_GEO_FIELDS,
            *partner_fields(),
        ],
    },
    "cultural_partner_activity_by_type": {
        "title": "Partenaires culturels actifs par type de partenaire",
        "description": "Nombre de partenaires culturels (lieux) actifs sur 365 jours "
        "glissants, par type de partenaire et département du lieu, depuis juin 2023. Un "
        "partenaire peut relever de plusieurs types : ne pas additionner les types. Un "
        "type sans partenaire actif dans le département n'a pas de ligne.",
        "kpi_doc": "kpis/partners/active_cultural_partners_by_type/",
        "fields": [
            month_field(
                "partition_month",
                "Mois",
                "Mois d'observation : la situation est mesurée à la fin du mois. Ne pas "
                "additionner les mois.",
            ),
            code_field(
                "partner_type",
                "Type de partenaire culturel",
                "Type de partenaire, déduit de l'activité déclarée du lieu",
                PARTNER_TYPES,
                "cinemas",
            ),
            *VENUE_GEO_FIELDS,
            plain_field(
                "total_active_partners_global",
                "Nombre de partenaires culturels actifs",
                "Nombre de partenaires culturels (lieux) du type ayant eu au moins une "
                f"offre individuelle ou collective {ACTIVE_PARTNER}",
                100,
            ),
        ],
    },
    "cultural_partner_booking_individual": {
        "title": "Réservations individuelles reçues par les partenaires culturels",
        "description": "Réservations individuelles utilisées et chiffre d'affaires "
        "généré pour les partenaires culturels, par mois d'utilisation et territoire du "
        "partenaire (et non du jeune), depuis janvier 2022. Une ligne par département, "
        "région et pour la France entière. Seules les réservations déjà intégrées à un "
        "remboursement sont comptées.",
        "kpi_doc": "kpis/partners/individual_bookings_venue_territory/",
        "fields": venue_booking_fields(
            [
                plain_field(
                    "total_bookings",
                    "Nombre de réservations individuelles",
                    "Nombre de réservations individuelles utilisées dans le mois et déjà "
                    f"intégrées à un remboursement. {SECRET}",
                    1000,
                    required=False,
                ),
                plain_field(
                    "total_revenue_amount",
                    "Chiffre d'affaires (€)",
                    f"Montant en euros des mêmes réservations. {SECRET}",
                    15000.5,
                    "number",
                    required=False,
                ),
            ]
        ),
    },
    "cultural_partner_booking_collective": {
        "title": "Réservations collectives reçues par les partenaires culturels",
        "description": "Réservations collectives (temps scolaire) reçues par les "
        "partenaires culturels et montants correspondants, par mois de création et "
        "territoire du partenaire (et non de l'établissement scolaire), depuis janvier "
        "2022. Une ligne par département, région et pour la France entière.",
        "kpi_doc": "kpis/collective/eac_collective_bookings/",
        "fields": venue_booking_fields(
            [
                plain_field(
                    "total_collective_bookings",
                    "Nombre de réservations collectives",
                    f"Nombre de {COLLECTIVE_BOOKING}, par mois de création. {SECRET}",
                    100,
                    required=False,
                ),
                plain_field(
                    "total_collective_amount_spent",
                    "Montant des réservations collectives (€)",
                    f"Montant en euros des mêmes réservations. {SECRET}",
                    30000.5,
                    "number",
                    required=False,
                ),
            ]
        ),
    },
    "institution_activity": {
        "title": "Établissements scolaires : participation et crédit collectif",
        "description": "Établissements scolaires crédités au titre du volet collectif, "
        "établissements ayant réservé, crédit octroyé et crédit dépensé depuis le début "
        "de l'année scolaire, par département de l'établissement. Années scolaires "
        "terminées uniquement, depuis 2022-2023.",
        "kpi_doc": "kpis/collective/institution_eac_participation_rate/",
        "fields": [
            SCHOOL_STOCK_MONTH,
            SCHOLAR_YEAR_FIELD,
            *SCHOOL_GEO_FIELDS,
            plain_field(
                "total_institutions",
                "Nombre d'établissements crédités",
                "Nombre d'établissements scolaires ayant reçu un crédit collectif pour "
                "l'année scolaire.",
                100,
            ),
            plain_field(
                "total_engaged_institutions",
                "Nombre d'établissements ayant réservé",
                "Parmi les établissements crédités, nombre de ceux ayant fait au moins "
                "une réservation collective non annulée depuis le début de l'année "
                "scolaire. Divisé par total_institutions, il donne la part "
                "d'établissements participants.",
                90,
            ),
            plain_field(
                "total_deposit",
                "Crédit octroyé (€)",
                "Crédit collectif en euros octroyé aux établissements pour toute l'année "
                "scolaire, répété sur chaque mois.",
                500000,
                "number",
            ),
            plain_field(
                "cumulative_amount_spent",
                "Crédit dépensé (€)",
                f"Montant en euros des {COLLECTIVE_BOOKING} depuis le début de l'année "
                "scolaire. Divisé par total_deposit, il donne la part de crédit "
                "consommée.",
                350000.5,
                "number",
            ),
        ],
    },
    "institution_booking_collective": {
        "title": "Réservations collectives des établissements scolaires",
        "description": "Réservations collectives faites par les établissements scolaires "
        "et montants correspondants, par mois et département de l'établissement. Années "
        "scolaires terminées uniquement, depuis 2022-2023.",
        "kpi_doc": "kpis/collective/eac_collective_bookings/",
        "fields": [
            SCHOOL_MONTH,
            SCHOLAR_YEAR_FIELD,
            *SCHOOL_GEO_FIELDS,
            plain_field(
                "total_collective_bookings",
                "Nombre de réservations collectives",
                f"Nombre de {COLLECTIVE_BOOKING}.",
                200,
            ),
            plain_field(
                "total_collective_amount_spent",
                "Montant des réservations collectives (€)",
                "Montant en euros des mêmes réservations, imputé au crédit collectif des "
                "établissements.",
                60000.5,
                "number",
            ),
        ],
    },
    "institution_booking_collective_by_domain": {
        "title": "Réservations collectives par domaine artistique et culturel",
        "description": "Réservations collectives faites par les établissements "
        "scolaires, par domaine artistique et culturel de l'offre, mois et département "
        "de l'établissement. Une offre peut avoir plusieurs domaines : la somme des "
        "domaines dépasse le total, donné par le jeu « institution_booking_collective ». "
        "Années scolaires terminées uniquement, depuis 2022-2023.",
        "kpi_doc": "kpis/collective/eac_bookings_by_domain/",
        "fields": [
            SCHOOL_MONTH,
            SCHOLAR_YEAR_FIELD,
            {
                "name": "educational_domain_name",
                "title": "Domaine artistique et culturel",
                "description": "Domaine d'éducation artistique et culturelle de l'offre, "
                "renseigné par le partenaire culturel.",
                "type": "string",
                "example": "Patrimoine",
                "constraints": {"required": True},
            },
            *SCHOOL_GEO_FIELDS,
            *school_booking_split("domaine"),
        ],
    },
    "institution_booking_collective_by_format": {
        "title": "Réservations collectives par format d'offre",
        "description": "Réservations collectives faites par les établissements "
        "scolaires, par format de l'offre, mois et département de l'établissement. Une "
        "offre peut avoir plusieurs formats : la somme des formats dépasse le total, "
        "donné par le jeu « institution_booking_collective ». Années scolaires terminées "
        "uniquement, depuis 2022-2023.",
        "kpi_doc": "kpis/collective/eac_bookings_by_format/",
        "fields": [
            SCHOOL_MONTH,
            SCHOLAR_YEAR_FIELD,
            code_field(
                "collective_offer_format",
                "Format de l'offre",
                "Format de l'offre collective, renseigné par le partenaire culturel",
                COLLECTIVE_FORMATS,
                "REPRESENTATION",
            ),
            *SCHOOL_GEO_FIELDS,
            *school_booking_split("format"),
        ],
    },
    "student_coverage": {
        "title": "Élèves ayant participé au volet collectif",
        "description": "Nombre d'élèves ayant participé à au moins une action "
        "d'éducation artistique et culturelle du volet collectif depuis le début de "
        "l'année scolaire, par département de l'établissement. Années scolaires "
        "terminées uniquement, depuis 2022-2023. Les classes de 6e et de 5e sont "
        "comptées à partir de 2023-2024. Le nombre total d'élèves éligibles n'est pas "
        "republié ici.",
        "kpi_doc": "kpis/collective/student_eac_participation_rate/",
        "fields": [
            SCHOOL_STOCK_MONTH,
            SCHOLAR_YEAR_FIELD,
            *SCHOOL_GEO_FIELDS,
            plain_field(
                "total_engaged_students",
                "Nombre d'élèves ayant participé",
                "Nombre d'élèves ayant participé à au moins une action depuis le début de "
                "l'année scolaire, d'après les effectifs agrégés transmis par ADAGE "
                "(ministère de l'Éducation nationale).",
                10000,
            ),
        ],
    },
}


def build_schema(resource, spec):
    model = f"exp_data_gouv__{resource}"
    version = spec.get("version", DEFAULT_VERSION)
    private = [
        field["name"]
        for field in spec["fields"]
        if field["name"].startswith(PRIVATE_COLUMNS)
    ]
    if private:
        raise ValueError(f"{resource}: private columns {private}")
    return {
        "$schema": "https://frictionlessdata.io/schemas/table-schema.json",
        "name": f"pass-culture-{resource.replace('_', '-')}",
        "title": spec["title"],
        "description": spec["description"],
        "version": version,
        "path": f"{RAW_URL}/{resource}/{version}/schema.json",
        "homepage": f"{REPO_URL}/tree/master/data_gouv",
        "countryCode": "FR",
        "licenses": [
            {
                "name": "etalab-2.0",
                "title": "Licence Ouverte / Open Licence version 2.0",
                "path": "https://www.etalab.gouv.fr/licence-ouverte-open-licence/",
            }
        ],
        "contributors": [
            {
                "title": "passe Culture - Pôle données",
                "email": "donnees@passculture.app",
                "role": "author",
            }
        ],
        "sources": [
            {
                "title": f"Modèle dbt {model}",
                "path": f"{REPO_URL}/blob/master/orchestration/dags/data_gcp_dbt/models/export/data_gouv/{model}.sql",
            },
            {
                "title": "Définition de l'indicateur (documentation, en anglais)",
                "path": f"{DOCS_URL}/dbt/{spec['kpi_doc']}",
            },
            {
                "title": "Méthode de protection statistique (en anglais)",
                "path": f"{DOCS_URL}/dbt/references/statistical_confidentiality/",
            },
        ],
        "missingValues": [""],
        "fields": spec["fields"],
    }


def main():
    for resource, spec in RESOURCES.items():
        content = build_schema(resource, spec)
        path = SCHEMAS_DIR / resource / content["version"] / "schema.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            json.dumps(content, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        print(path)


if __name__ == "__main__":
    main()
