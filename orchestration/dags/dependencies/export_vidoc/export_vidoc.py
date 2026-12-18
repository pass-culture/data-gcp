from typing import Any, Dict, List

from common.config import ENV_SHORT_NAME

S3_SECRET_NAME = f"dbt_export_s3_config_snum_{ENV_SHORT_NAME}"

CUMULATIVE_ACTIVATED_PARTNERS = [
    f"total_cumulative_activated_partners_{channel}"
    for channel in (
        "global",
        "individual",
        "collective",
        "dual_part",
        "individual_only",
        "collective_only",
    )
]

# Columns exported to the prod bucket: the validated vidoc KPIs (see
# _dbt_docs/kpis), so that new columns can be added to the exp_vidoc__* models
# without being sent to prod. The dev and staging buckets get all the columns of
# these tables, for the VIDOC team to build the next indicators.
VIDOC_MODELS = {
    "diversity": [
        "deposit_expiration_month",
        "region_name",
        "region_code",
        "department_name",
        "department_code",
        "is_in_qpv",
        "macro_density_label",
        "micro_density_label",
        "total_expired_deposit_beneficiaries",
        "total_3plus_category_booked_beneficiaries",
        # lot 2.1: FI2.3, FI2.4, FI3.1, FI3.2
        *[f"total_{n}plus_category_booked_beneficiaries" for n in (1, 2, 4, 5)],
        *[
            f"total_spent_share_{bucket}_beneficiaries"
            for bucket in ["0"] + [f"{low}_{low + 10}" for low in range(0, 100, 10)]
        ],
        "total_deposit_amount_at_expiration",
        "total_actual_amount_spent_at_expiration",
        "total_distinct_venue_booked_at_expiration",
    ],
    "diversity_by_category": [
        "deposit_expiration_month",
        "region_name",
        "region_code",
        "department_name",
        "department_code",
        "is_in_qpv",
        "macro_density_label",
        "micro_density_label",
        "offer_category_id",
        "total_category_booked_beneficiaries",
    ],
    "beneficiary": [
        "partition_month",
        "region_name",
        "region_code",
        "department_name",
        "department_code",
        "age_at_calculation",
        "is_in_qpv",
        "macro_density_label",
        "micro_density_label",
        "total_beneficiaries",
        "total_actual_beneficiaries",
    ],
    "population_coverage": [
        "partition_month",
        "birth_month",
        "milestone_age",
        "department_code",
        "department_name",
        "region_name",
        "region_code",
        "total_population_last_12_months",
    ],
    "beneficiary_coverage": [
        "partition_month",
        "region_name",
        "region_code",
        "department_name",
        "department_code",
        "milestone_age",
        "total_beneficiaries_last_12_months",
    ],
    # lot 2.2: FI3.3, fine cells department x QPV x density x category
    # (masked rows < 5 young people, < 20 for the categories); VIDOC sums them
    "beneficiary_booking": [
        "partition_month",
        "region_code",
        "region_name",
        "department_code",
        "department_name",
        "territory_group",
        "is_in_qpv",
        "macro_density_label",
        "micro_density_label",
        "offer_category_id",
        "is_low_count",
        "total_used_bookings",
        "total_used_amount",
    ],
    # lot 2.2: FI4.2, FI4.3 (active and cumulative activated partners)
    "cultural_partner_activity": [
        "partition_month",
        "partner_region_name",
        "partner_region_code",
        "partner_department_name",
        "partner_department_code",
        "partner_is_in_qpv",
        "partner_macro_density_label",
        "partner_micro_density_label",
        *[
            f"total_active_partners_{channel}"
            for channel in (
                "global",
                "individual",
                "collective",
                "dual_part",
                "individual_only",
                "collective_only",
            )
        ],
        *CUMULATIVE_ACTIVATED_PARTNERS,
    ],
    "cultural_partner_activity_by_type": [
        "partition_month",
        "partner_region_name",
        "partner_region_code",
        "partner_department_name",
        "partner_department_code",
        "partner_is_in_qpv",
        "partner_macro_density_label",
        "partner_micro_density_label",
        "partner_type",
        *[
            f"total_active_partners_{channel}"
            for channel in (
                "global",
                "individual",
                "collective",
                "dual_part",
                "individual_only",
                "collective_only",
            )
        ],
        *CUMULATIVE_ACTIVATED_PARTNERS,
    ],
    # detail of the partners active in the current month (public lists, no
    # amounts, no SIRET); one is_<type> flag per type of get_partner_types
    "cultural_partner_list": [
        "partition_month",
        "venue_id",
        "venue_name",
        "offerer_id",
        "offerer_name",
        "venue_type_label",
        "venue_labels",
        "is_active_individual",
        "is_active_collective",
        "is_active_dual_part",
        "last_individual_bookable_date",
        "last_collective_bookable_date",
        "partner_region_name",
        "partner_region_code",
        "partner_department_name",
        "partner_department_code",
        "partner_is_in_qpv",
        "partner_macro_density_label",
        "partner_micro_density_label",
        *[
            f"is_{partner_type}"
            for partner_type in (
                "cinemas",
                "tag_cinemas_art_et_essai",
                "librairies",
                "tag_librairies_lir",
                "spectacle_vivant",
                "tag_spectacle_vivant_labels",
                "musique_live",
                "musee",
                "tag_musee_labels",
                "arts_visuels_plastiques_galeries",
                "autre",
                "bibliotheques_ou_mediatheques",
                "centre_culturel",
                "pratique_art",
                "culture_scientifique",
                "festival",
                "jeux_videos",
                "magasins_arts_creatifs",
                "musique_disquaire",
                "musique_instrument",
                "offre_numerique",
                "patrimoine_tourisme",
            )
        ],
    ],
    # lot 2.3: FI5.1 (ADAGE counts, stocks since September)
    "student_coverage": [
        "partition_month",
        "scholar_year",
        "region_code",
        "region_name",
        "academy_name",
        "department_code",
        "department_name",
        "total_eligible_students",
        "total_engaged_students",
    ],
    # lot 2.3: FI5.2, FI5.3 (stocks since September)
    "institution_activity": [
        "partition_month",
        "scholar_year",
        "region_code",
        "region_name",
        "academy_name",
        "department_code",
        "department_name",
        "total_institutions",
        "total_engaged_institutions",
        "total_ever_credited_institutions",
        "total_deposit",
        "cumulative_deposit",
        "cumulative_amount_spent",
        "cumulative_reimbursed_amount",
    ],
    # lot 2.3: FI5.4, bookings by creation month and actions by event month
    "institution_booking_collective": [
        "partition_month",
        "scholar_year",
        "institution_region_code",
        "institution_region_name",
        "institution_academy_name",
        "institution_department_code",
        "institution_department_name",
        "total_collective_bookings",
        "total_collective_amount_spent",
        "total_actions",
        "total_action_amount",
    ],
    # lot 2.3: FI5.5, FI5.6 (domains and formats are not summable)
    "institution_booking_collective_by_domain": [
        "partition_month",
        "scholar_year",
        "educational_domain_name",
        "institution_region_code",
        "institution_region_name",
        "institution_academy_name",
        "institution_department_code",
        "institution_department_name",
        "total_collective_bookings",
        "total_collective_booking_amount",
        "total_collective_tickets",
        "total_labelled_collective_bookings",
        "total_collective_institutions",
        "cumulative_total_collective_institutions",
    ],
    "institution_booking_collective_by_format": [
        "partition_month",
        "scholar_year",
        "collective_offer_format",
        "institution_region_code",
        "institution_region_name",
        "institution_academy_name",
        "institution_department_code",
        "institution_department_name",
        "total_collective_bookings",
        "total_collective_booking_amount",
        "total_collective_tickets",
        "total_collective_institutions",
        "cumulative_total_collective_institutions",
    ],
}


def generate_table_configs(models: Dict[str, List[str]]) -> List[Dict[str, Any]]:
    """
    dbt model `exp_vidoc__<name>` is aliased in BigQuery to
    `export_vidoc_{env}.<name>` (see `generate_alias_name` macro), then its
    `columns` (all of them outside prod) are exported to
    `s3://<bucket>/exp_vidoc__<name>/` (bucket resolved from the S3 secret).
    """
    return [
        {
            "dbt_model": f"exp_vidoc__{name}",
            "bigquery_dataset_name": f"export_vidoc_{ENV_SHORT_NAME}",
            "bigquery_table_name": name,
            "columns": columns if ENV_SHORT_NAME == "prod" else ["*"],
            "s3_prefix": f"exp_vidoc__{name}",
        }
        for name, columns in models.items()
    ]


TABLES_CONFIGS = generate_table_configs(VIDOC_MODELS)
