{% docs column__venue_id %} Unique identifier for the venue. {% enddocs %}
{% docs column__venue_name %} Name of the venue. {% enddocs %}
{% docs column__venue_public_name %} Name of the venue displayed on the application. Can be different of the venue_name if the partner want display a more descriptive name for example. {% enddocs %}
{% docs column__venue_booking_email %} Email displayed on the application, can be used to book the offer or reach to the partner. {% enddocs %}
{% docs column__venue_street %} Street address of the venue. {% enddocs %}
{% docs column__venue_latitude %} Latitude coordinate of the venue. {% enddocs %}
{% docs column__venue_longitude %} Longitude coordinate of the venue. {% enddocs %}
{% docs column__venue_department_code %} Department code of the venue. {% enddocs %}
{% docs column__venue_postal_code %} Postal code of the venue. {% enddocs %}
{% docs column__venue_city %} Name of the city where the venue is located, at the arrondissement level for Paris, Lyon and Marseille (e.g. `Paris 1er Arrondissement`). {% enddocs %}
{% docs column__venue_city_code %} INSEE code of the city where the venue is located, at the arrondissement level for Paris, Lyon and Marseille (e.g. `75101`). {% enddocs %}
{% docs column__venue_municipality_code %} INSEE code of the municipality (commune) where the venue is located: the parent municipality for the arrondissements of Paris, Lyon and Marseille (`75056`, `69123`, `13055`), the same as `venue_city_code` everywhere else. {% enddocs %}
{% docs column__venue_municipality_label %} Name of the municipality (commune) of `venue_municipality_code` (e.g. `Paris` for every Paris arrondissement). {% enddocs %}
{% docs column__venue_siret %} SIRET number of the venue. A venue may not have a SIRET (especially when it hosts public but does not belong to the offerer. Exemple : a theater company performs a play in a concert hall they don't own.) {% enddocs %}
{% docs column__venue_managing_offerer_id %} ID of the offerer who manage the venue. One offerer can have multiple venues. {% enddocs %}
{% docs column__venue_creation_date %} Date when the venue was created on the application. {% enddocs %}
{% docs column__venue_is_permanent %} Indicates if the venue is permanent. A permanent venue is a venue that can receive public permanently, that can propose offers, and that is managed by the partner. Permanent venues exemple : a library, a cinema. Non permanent venues example : a public garden that hosted a festival once, or a theater that hosted a concert once - it can be permanent for the partner who owns the theater, but not for the partner who is hosted once in this place. {% enddocs %}
{% docs column__venue_is_open_to_public %} This field will replace the venue_is_permanent field (mid-2025), as part of the offer-adresse project. It is a venue that can receive public permanently, that can propose offers, and that is managed by the partner. {% enddocs %}
{% docs column__venue_is_acessibility_synched %} Indicates if the venue is linked to an Acceslibre record (acceslibre.beta.gouv.fr, the national accessibility database of places open to the public): its accessibility information is synchronized from Acceslibre. FALSE does not mean the accessibility is unknown: the partner may have declared it by hand in the pro portal. {% enddocs %}
{% docs column__venue_audio_disability_compliant %} Indicates if the venue is declared accessible to people with a hearing disability. NULL when this accessibility has not been filled in for the venue; FALSE means declared not accessible. {% enddocs %}
{% docs column__venue_mental_disability_compliant %} Indicates if the venue is declared accessible to people with a mental or cognitive disability. NULL when this accessibility has not been filled in for the venue; FALSE means declared not accessible. {% enddocs %}
{% docs column__venue_motor_disability_compliant %} Indicates if the venue is declared accessible to people with reduced mobility. NULL when this accessibility has not been filled in for the venue; FALSE means declared not accessible. {% enddocs %}
{% docs column__venue_visual_disability_compliant %} Indicates if the venue is declared accessible to people with a visual disability. NULL when this accessibility has not been filled in for the venue; FALSE means declared not accessible. {% enddocs %}
{% docs column__venue_type_label %} Type of the venue ('Musée', 'Cinéma','Librairie', etc). Selected by the partner in a drop-down list during subscription. If you need to study bookings and offers per cultural sector, use the offer categories instead. "Autre" category contains many administrative venues of live performance actors and local authorities. NB : this venue_type_label segmentation is limited and currently being revised.  {% enddocs %}
{% docs column__venue_activity %} V2 Type of the venue ('Musée', 'Cinéma','Librairie', etc). Selected by the partner in a drop-down list during subscription. If you need to study bookings and offers per cultural sector, use the offer categories instead. NB : this is the new version of venue_type_label segmentation which is currently being revised. This field enables dual-writing during the data backfill phase. {% enddocs %}
{% docs column__venue_label %} Label of the venue. The label is appended by the Ministry as token of quality and standing in its category. {% enddocs %}
{% docs column__venue_humanized_id %} Unique identifier of the venue. {% enddocs %}
{% docs column__venue_backoffice_link %} Backoffice link for the venue. {% enddocs %}
{% docs column__venue_region_name %} Region name where the venue is located. {% enddocs %}
{% docs column__venue_region_code %} Region code where the venue is located. {% enddocs %}
{% docs column__venue_epci %} EPCI name of the venue. {% enddocs %}
{% docs column__venue_epci_code %} EPCI code of the venue. {% enddocs %}
{% docs column__venue_density_label %} Detailed density label of the venue's location. {% enddocs %}
{% docs column__venue_macro_density_label %} Macro density label of the venue's location (urbain, rural) {% enddocs %}
{% docs column__venue_academy_name %} Academy of the venue. {% enddocs %}
{% docs column__venue_targeted_audience %} Targeted audience for the venue : individual, educational, both.  {% enddocs %}
{% docs column__venue_description %} Description of the venue written by the partner. {% enddocs %}
{% docs column__venue_withdrawal_details %} Facultative description of the withdrawal in the venue. {% enddocs %}
{% docs column__venue_contact_phone_number %} Contact phone number of the venue displayed on the application (venue page). {% enddocs %}
{% docs column__venue_contact_email %} Contact email for the venue displayed on the application (venue page). {% enddocs %}
{% docs column__venue_contact_website %} Contact website for the venue displayed on the application. {% enddocs %}
{% docs column__venue_pc_pro_link %} PC Pro link for the venue. {% enddocs %}
{% docs column__venue_iris_internal_id %} Internal IRIS identifier for the venue. {% enddocs %}
{% docs column__venue_density_level %} ID of the density level of the venue (cf venue_density_label). {% enddocs %}
{% docs column__venue_department_name %} Department name where of the venue. {% enddocs %}
{% docs column__venue_has_siret %}Indicates whether the venue has a SIRET.{% enddocs %}
{% docs column__venue_in_qpv %}Indicates whether the venue is in a City Policy Priority Neighborhood.{% enddocs %}
{% docs column__venue_qpv_code %}Code of the QPV (Quartier Prioritaire de la Ville) containing the venue's geocoded address, null otherwise. QPV membership is computed on the geocoded address, not derived from the IRIS.{% enddocs %}
{% docs column__venue_qpv_name %}Name of the QPV containing the venue's geocoded address; `hors QPV` if the venue is geocoded outside any QPV; `non localisé` if the venue is not geocoded (same convention as `venue_in_qpv`: true / false / null).{% enddocs %}
{% docs column__venue_qpv_municipality %}Municipality (commune) label of the QPV containing the venue, null if the venue is not in a QPV.{% enddocs %}
{% docs column__venue_in_zrr %}Indicates whether the venue is in a municipality classified (fully or partially) in the last ZRR zoning (Zone de Revitalisation Rurale, ended on 2024-06-30). Null when the venue is not located.{% enddocs %}
{% docs column__venue_in_frr %}Indicates whether the venue is in a municipality classified in the France Ruralités Revitalisation zoning (FRR socle, FRR+, partial or La Réunion special rural zone), the zoning that replaced the ZRR on 2024-07-01. Null when the venue is not located.{% enddocs %}
{% docs column__venue_in_frr_plus %}Indicates whether the venue is in a municipality classified FRR+ (reinforced level of the France Ruralités Revitalisation zoning). Null when the venue is not located.{% enddocs %}
{% docs column__venue_rural_city_type %}Type of rural city of the venue.{% enddocs %}
{% docs column__venue_seniority %}Seniority of the venue in days.{% enddocs %}
{% docs column__venue_image_source %}Origin of venue image : google, offerer, default_category.{% enddocs %}
{% docs column__venue_adage_inscription_date %}Date when the venue was synchonized on Adage (able to publish collective offers) .{% enddocs %}
{% docs column__total_distinct_headline_offers %}Number of distinct offers which were headlined on the app venue page.{% enddocs %}
{% docs column__has_headline_offer %}Indicates if an offer is currently headlined on the app venue page.{% enddocs %}
{% docs column__first_headline_offer_date %}First date of headline offer on the app venue page.{% enddocs %}
{% docs column__last_headline_offer_date %}Last date of headline offer on the app venue page.{% enddocs %}
{% docs column__venue_business_activity_code %} Code of the business activity of the venue. {% enddocs %}

/* To rename into venue_*** */
{% docs column__is_active_last_30days %} Analytical field: Indicates if it was active in the last 30 days. {% enddocs %}
{% docs column__is_active_current_year %} Analytical field: Indicates if it is active in the current year. {% enddocs %}
{% docs column__is_individual_active_last_30days %} Analytical field: Indicates if it had individual activity in the last 30 days. {% enddocs %}
{% docs column__is_individual_active_current_year %} Analytical field: Indicates if it has individual activity in the current year. {% enddocs %}
{% docs column__is_collective_active_last_30days %} Analytical field: Indicates if it had collective activity in the last 30 days. {% enddocs %}
{% docs column__is_collective_active_current_year %} Analytical field: Indicates if it has collective activity in the current year. {% enddocs %}
{% docs column__banner_url %}Venue image url.{% enddocs %}
{% docs column__venue_volunteering_url %}URL where users can find volunteering information for the venue.{% enddocs %}
