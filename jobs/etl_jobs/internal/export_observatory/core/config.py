"""What the files contain: source tables, fields of each block, key figures."""

TABLES = [
    "territory",
    "beneficiary",
    "beneficiary_coverage",
    "cultural_partner_activity",
    "cultural_partner_activity_by_type",
    "cultural_partner_booking",
    "beneficiary_booking",
    "diversity",
    "diversity_by_category",
    "diversity_amount",
    "institution_activity",
    "institution_activity_series",
    "student_coverage",
    "institution_booking_collective_by_domain",
    "institution_booking_collective_by_format",
]

FIELD_BLOCKS = {
    "beneficiary": [
        "total_beneficiaries",
        "total_actual_beneficiaries",
        "share_in_qpv",
        "share_rural",
    ],
    "diversity": [
        "total_expired_deposit_beneficiaries",
        "share_3plus_category_booked_beneficiaries",
    ],
    "student_coverage": [
        "scholar_year",
        "total_engaged_students",
        "share_engaged_students",
    ],
}

CULTURAL_PARTNER_ACTIVITY_FIELDS = [
    "total_active_partners_global",
    "total_cumulative_activated_partners_global",
    "share_active_partners_collective",
]
PARTNER_CHANNELS = [
    ("individual_only", "Individuel uniquement"),
    ("dual_part", "Les deux volets"),
    ("collective_only", "Collectif uniquement"),
]

INSTITUTION_ACTIVITY_FIELDS = [
    "scholar_year",
    "total_institutions",
    "total_engaged_institutions",
    "share_engaged_institutions",
    "total_collective_bookings",
    "total_collective_amount_spent",
    "share_deposit_spent",
]

INDIVIDUAL_BOOKING_FIELDS = ["total_bookings", "total_revenue_amount"]
COLLECTIVE_BOOKING_FIELDS = [
    "total_collective_bookings",
    "total_collective_amount_spent",
]

KEY_FIGURES = [
    {
        "block": "beneficiary_coverage",
        "series": "19",
        "field": "last_value",
        "label": "des 18 ans inscrits",
    },
    {
        "block": "beneficiary",
        "field": "total_actual_beneficiaries",
        "label": "bénéficiaires actuels",
    },
    {
        "block": "cultural_partner_activity",
        "field": "total_active_partners_global",
        "label": "partenaires actifs",
    },
    {
        "block": "diversity",
        "field": "share_3plus_category_booked_beneficiaries",
        "label": "réservent 3+ catégories",
    },
    {
        "block": "diversity_amount",
        "series": "spent",
        "field": "last_value",
        "label": "dépensés à l’expiration",
    },
    {
        "block": "institution_activity",
        "field": "share_engaged_institutions",
        "label": "des établissements actifs",
    },
]
HOME_KEY_FIGURES = [
    {
        "block": "beneficiary",
        "field": "total_beneficiaries",
        "label": "jeunes crédités depuis 2021",
    },
    {
        "block": "beneficiary_coverage",
        "series": "19",
        "field": "last_value",
        "label": "des jeunes de 18 ans inscrits",
    },
    {
        "block": "cultural_partner_activity",
        "field": "total_active_partners_global",
        "label": "partenaires culturels actifs",
    },
]

LEVEL_ORDER = {"country": 0, "region": 1, "drom": 2, "com": 3, "department": 4}
