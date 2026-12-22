"""Preprocessing constants."""

# Subcategories linked to backend products by the product workflow; the others
# only go through the offer workflow.
SYNCHRO_SUBCATEGORIES = [
    "SUPPORT_PHYSIQUE_MUSIQUE_VINYLE",
    "LIVRE_PAPIER",
    "SUPPORT_PHYSIQUE_MUSIQUE_CD",
    "SEANCE_CINE",
]
UNKNOWN_PERFORMER = "unkn"

# Candidates column set by the candidates query in `live`: offers with an
# identifier link, which skip the product workflow and anchor offer clusters.
ANCHOR_COLUMN = "is_identifier_anchor"
