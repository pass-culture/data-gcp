select collective_offer_format, collective_offer_format_label
from
    unnest(
        [
            struct(
                "REPRESENTATION" as collective_offer_format,
                "Représentation" as collective_offer_format_label
            ),
            struct(
                "PROJECTION_AUDIOVISUELLE" as collective_offer_format,
                "Projection audiovisuelle" as collective_offer_format_label
            ),
            struct(
                "ATELIER_DE_PRATIQUE" as collective_offer_format,
                "Atelier de pratique" as collective_offer_format_label
            ),
            struct(
                "VISITE_GUIDEE" as collective_offer_format,
                "Visite guidée" as collective_offer_format_label
            ),
            struct(
                "CONFERENCE_RENCONTRE" as collective_offer_format,
                "Conférence, rencontre" as collective_offer_format_label
            ),
            struct(
                "VISITE_LIBRE" as collective_offer_format,
                "Visite libre" as collective_offer_format_label
            ),
            struct(
                "CONCERT" as collective_offer_format,
                "Concert" as collective_offer_format_label
            ),
            struct(
                "FESTIVAL_SALON_CONGRES" as collective_offer_format,
                "Festival, salon, congrès" as collective_offer_format_label
            )
        ]
    )
