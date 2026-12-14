{% docs column__user_academy_name %} Academy name associated with the user's registered address. {% enddocs %}
{% docs column__user_activated_at %} Date when the user's account was activated. Corresponds to the first booking date for users in experiment phase, and to user creation date for all users after the experiment phase. {% enddocs %}
{% docs column__user_activity %} User's registered activity (student, apprentice, unemployed etc). Registered at first grant deposit and updated when the user applies for its GRANT_18. {% enddocs %}
{% docs column__user_age %} Current age of the user. {% enddocs %}
{% docs column__user_birth_date %} Birth date of the user. {% enddocs %}
{% docs column__user_civility %} Registered civility of the user (male, female). Information collected during registration.{% enddocs %}
{% docs column__user_city %} Name of the city associated with the user's registered address, at the arrondissement level for Paris, Lyon and Marseille (e.g. `Paris 1er Arrondissement`). {% enddocs %}
{% docs column__user_city_code %} INSEE code of the city associated with the user's registered address, at the arrondissement level for Paris, Lyon and Marseille (e.g. `75101`). {% enddocs %}
{% docs column__user_municipality_code %} INSEE code of the municipality (commune) associated with the user's registered address: the parent municipality for the arrondissements of Paris, Lyon and Marseille (`75056`, `69123`, `13055`), the same as `user_city_code` everywhere else. {% enddocs %}
{% docs column__user_municipality_label %} Name of the municipality (commune) of `user_municipality_code` (e.g. `Paris` for every Paris arrondissement). {% enddocs %}
{% docs column__user_created_at %} Date when the user account was created. {% enddocs %}
{% docs column__user_department_code %} Department code associated with the user's registered address. {% enddocs %}
{% docs column__user_department_name %} Department name associated with the user's registered address. {% enddocs %}
{% docs column__user_density_label %} String column. Label of the INSEE municipal density grid (grille communale de densité, 7 levels) of the municipality of the user's registered address; 'non localisé' when not located. It reflects the user's last known address (geocoded in a full pass in February–March 2025, then re-geocoded as users change address), not necessarily their current residence. {% enddocs %}
{% docs column__user_density_level %} Integer column. Density level of the user's registered address. Ranges from 1 (highly urban) to 7 (highly rural). It reflects the user's last known address (geocoded in a full pass in February–March 2025, then re-geocoded as users change address), not necessarily their current residence. {% enddocs %}
{% docs column__user_epci %} Name of the EPCI (Établissement Public de Coopération Intercommunale) of the user's registered address; 'non localisé' when not located. It reflects the user's last known address (geocoded in a full pass in February–March 2025, then re-geocoded as users change address), not necessarily their current residence. {% enddocs %}
{% docs column__user_humanized_id %} Human-readable identifier for the user. {% enddocs %}
{% docs column__user_id %} Unique identifier for a user. {% enddocs %}
{% docs column__user_iris_internal_id %} Internal IRIS identifier associated with the user's registered address. IRIS (Ilots Regroupés pour l'Information Statistique) are small, standardized geographic units used for detailed statistical analysis in France. {% enddocs %}
{% docs column__user_is_active %} Boolean. Indicates if the user's account is currently active (the user can access it, irrespective of grant status). An active account is not necessarily a current beneficiary: its credit can be expired or spent. {% enddocs %}
{% docs column__user_is_current_beneficiary %} Boolean. TRUE when the user still has usable credit: their last deposit has not expired, the amount of its used bookings is below the deposit amount, and the account is active. {% enddocs %}
{% docs column__user_is_in_education %} Boolean. Indicates if the user is in education, based on their registered activity. According to the INSEE, a user is considered to be in education if they fall under one of the following categories: Middle school student (Collégien), High school student (Lycéen), University student (Étudiant), Apprentice (Apprenti), Work-study student (Alternant). {% enddocs %}
{% docs column__user_is_in_qpv %} Boolean. TRUE when the user's geocoded address falls inside a priority neighbourhood (QPV). Membership is computed on the geocoded address, not derived from the IRIS: one IRIS can mix addresses in and out of QPVs. {% enddocs %}
{% docs column__user_is_priority_public %} Boolean. Indicates if the user considered as a pass Culture priority public (users that are either residing in a rural area, in a QPV or are not in education). {% enddocs %}
{% docs column__user_is_unemployed %} Boolean. Indicates if the user is unemployed as per its registered activity. {% enddocs %}
{% docs column__user_macro_density_label %} Two-class density of the user's registered address, derived from the INSEE municipal density grid: 'urbain' (levels 1 to 4), 'rural' (levels 5 to 7), or 'non localisé' when the address cannot be attached to a municipality. It reflects the user's last known address (geocoded in a full pass in February–March 2025, then re-geocoded as users change address), not necessarily their current residence. {% enddocs %}
{% docs column__user_postal_code %} Postal code of the user's registered address. {% enddocs %}
{% docs column__user_region_code %} Region code of the user's registered address. {% enddocs %}
{% docs column__user_region_name %} Region name of the user's registered address. {% enddocs %}
{% docs column__user_school_type %} Type of school the user is enrolled in: Centre de formation apprentis, Collège privé, Collège public, Lycée agricole, Lycée maritime, Lycée militaire, Lycée privé, Lycée public, À domicile (CNED, institut de santé, etc.). {% enddocs %}
{% docs column__user_seniority %} Days between user account creation date and current date. {% enddocs %}
{% docs column__user_suspension_reason %} Reason of the account's current suspension: the reason of its latest suspension action (USER_SUSPENDED in the action history). NULL when the account was never suspended, or was unsuspended since (USER_UNSUSPENDED). A suspension the user asks for, from the app or through support, is a three-step lifecycle: 'upon user request' (account suspended, still within the withdrawal period, neither deleted nor anonymised: it can be reactivated), then 'deleted' (normally set automatically at the end of the withdrawal period), then 'waiting for anonymization' before the account is anonymised. Other values are suspensions decided by pass Culture or reported by the user, e.g. 'end of eligibility', 'fraud suspicion', 'hacking fraud', 'suspicious login reported by user', 'duplicate reported by user'. An account can be active again without an unsuspension action (mostly after 'end of eligibility'): whether it can be accessed is user_is_active. {% enddocs %}
{% docs column__user_suspension_date %} Date of the account's current suspension (its latest USER_SUSPENDED action); NULL when the account is not suspended. With user_suspension_reason = 'upon user request', it starts the withdrawal period after which the account is deleted. {% enddocs %}
{% docs column__user_has_enabled_marketing_email %} Indicates if the user has accepted to receive marketing emails. {% enddocs %}
{% docs column__user_has_enabled_marketing_push %} Indicates if the user has accepted to received marketing push. {% enddocs %}
{% docs column__user_role %} Role assigned to the user account in the source application. {% enddocs %}
{% docs column__global_user_role %} Role assigned to the user account. Pro and admin accounts are excluded from this table, so only beneficiary roles remain; NULL for general public users (no role). {% enddocs %}
{% docs column__user_address %} User's registered address. Registered at first grant deposit and updated when the user applies for its GRANT_18. {% enddocs %}
{% docs column__user_last_connection_date %} Date of the user's last connection. {% enddocs %}
{% docs column__user_is_email_validated %} Boolean. Indicates if the user's email is validated. {% enddocs %}
{% docs column__user_phone_validation_status %} Status of the user's phone validation step. {% enddocs %}
{% docs column__user_has_validated_email %} Indicates if the user has validated their email. {% enddocs %}
{% docs column__user_currently_subscribed_themes %} Users themes subscribed. Users can subscribe to themes (cinema, music) to receive custom communication related to those themes. {% enddocs %}
{% docs column__user_is_theme_subscribed %} Boolean. Indicates whether a user has subscribed to at least one theme. {% enddocs %}
{% docs column__user_last_deposit_expiration_date %} Expiration date of the user's last deposit. {% enddocs %}
{% docs column__user_last_deposit_amount %} Amount of the last deposit received by the user. {% enddocs %}
{% docs column__user_first_deposit_type %} Type of the user's first deposit, can be GRANT_18, GRANT_15_17, GRANT_17_18, GRANT_FREE. {% enddocs %}
{% docs column__user_current_deposit_type %} Type of the user's current deposit. {% enddocs %}
{% docs column__user_first_deposit_reform_category %} The first deposit reform category associated with the user. {% enddocs %}
{% docs column__user_current_deposit_reform_category %} The current deposit reform category associated with the user. {% enddocs %}
{% docs column__user_expiration_month %} Month of the user's credit expiration {% enddocs %}
{% docs column__days_between_activation_date_and_first_booking_date %} Number of days between the user's activation date and their first booking date. {% enddocs %}
{% docs column__days_between_activation_date_and_first_booking_paid %} Number of days between the user's activation date and their first paid booking. {% enddocs %}
{% docs column__user_first_booking_type %} Offer category of the user's first booking. {% enddocs %}
{% docs column__user_first_paid_booking_type %} Offer category of the user's first paid booking. {% enddocs %}
{% docs column__user_first_deposit_amount %} Amount of the user's first deposit received. {% enddocs %}
{% docs column__user_has_added_offer_to_favorites %} Boolean. Indicates if the user has added any offer to their favorites. {% enddocs %}
{% docs column__user_qpi_subcategories %} QPI stands for 'Initial Practice Questionnaires'. We asked young users about their cultural practices before using the Pass, resulting in a list of subcategories used during the cold start to display offers based on these initial practices. {% enddocs %}
{% docs column__user_modified_at %} Timestamp at which user has updated its informations. {% enddocs %}
{% docs column__user_age_at_creation %} The age of the user at the time of creation of the user profile, calculated as the difference between the user's creation date and the user's date of birth. {% enddocs %}
{% docs column__user_age_at_booking %} The age of the user at the time of booking, calculated as the difference between the booking date and the user's date of birth. {% enddocs %}
{% docs column__user_age_at_deposit %} The age of the user at the time of deposit, calculated as the difference between the deposit date and the user's date of birth. {% enddocs %}
{% docs column__user_age_at_first_deposit %} The age of the user at the time of the first deposit on their account, calculated as the difference between the deposit date and the user's date of birth. {% enddocs %}
{% docs column__user_age_at_last_deposit %} The age of the user at the time of the last deposit made on their account, calculated as the difference between the deposit date and the user's date of birth. {% enddocs %}
{% docs column__user_address_geocode_type %} Geocode precision type (street, municipality, etc) of the user's registered address. {% enddocs %}
{% docs column__user_address_latitude %} Latitude of the user's registered address. {% enddocs %}
{% docs column__user_address_longitude %} Longitude of the user's registered address. {% enddocs %}
{% docs column__user_address_raw %} Raw address of the user's registered address. {% enddocs %}
{% docs column__user_category %} User category derived from the user's role and age: the user's role when the user has one; otherwise an age bracket, separating users aged 15 or 16 from the other users without a role. NULL when the user has neither a role nor a known age. {% enddocs %}
{% docs column__user_action_type %} Type of action that triggered the user information record. Possible values: INFO_MODIFIED (user modified their profile), PROFILE_COMPLETION (initial profile completion during registration). {% enddocs %}
{% docs column__user_previous_activity %} User's activity status before the current change. {% enddocs %}
{% docs column__user_previous_address %} User's address before the current change. {% enddocs %}
{% docs column__user_previous_city %} User's city before the current change. {% enddocs %}
{% docs column__user_previous_postal_code %} User's postal code before the current change. {% enddocs %}
{% docs column__user_longitude %} Longitude of the user's location. Derived from geocoded address when available, otherwise from postal code centroid. {% enddocs %}
{% docs column__user_latitude %} Latitude of the user's location. Derived from geocoded address when available, otherwise from postal code centroid. {% enddocs %}
{% docs column__user_age_at_info_creation %} User's age in years at the time the information record was created. {% enddocs %}
{% docs column__user_qpv_code %} Code of the QPV (Quartier Prioritaire de la Ville) if the user's geocoded address is in a priority neighborhood, null otherwise. QPV membership is computed on the geocoded address, not derived from the IRIS. {% enddocs %}
{% docs column__user_history_qpv_code %} Code of the QPV (Quartier Prioritaire de la Ville) containing the location of this history row, null otherwise. Located from the postal-code centroid unless the row's address matches the latest geocoded address, so it is not the QPV of the user's current address. {% enddocs %}
{% docs column__user_qpv_name %} Name of the QPV (Quartier Prioritaire de la Ville) containing the location of this history row, null otherwise. Located from the postal-code centroid unless the row's address matches the latest geocoded address, so it is not the QPV of the user's current address. {% enddocs %}
{% docs column__user_beneficiary_qpv_name %} Name of the QPV (Quartier Prioritaire de la Ville) if the user's last geocoded address is in a priority neighborhood; `hors QPV` if the address is geocoded outside any QPV; `non localisé` if the address is not geocoded. QPV membership is computed on the geocoded address, not derived from the IRIS. {% enddocs %}
{% docs column__user_qpv_municipality %} Municipality (commune) label of the QPV containing the user's geocoded address, null if the user is not in a QPV. {% enddocs %}
{% docs column__user_epci_code %} Code of the EPCI (Etablissement Public de Cooperation Intercommunale) where the user is located. {% enddocs %}
{% docs column__user_density_macro_level %} Two-class density of the address of this history row: 'urbain' (municipal grid levels 1 to 4) or 'rural' (5 to 7), NULL when not located. Located like user_density_label of this table (geocoded coordinates when the address matches the latest geocoded one, else postal-code centroid). {% enddocs %}
{% docs column__user_history_density_label %} String column. Density label of the address as entered at that point of the history. It is located from the geocode of that version's address, the same geocoding as user_density_label on the beneficiary tables, or from the centroid of the postal code while that address is waiting to be geocoded. {% enddocs %}
{% docs column__info_history_rank %} Sequential rank of information changes for each user (0 = first record, 1 = second, etc.). {% enddocs %}
{% docs column__has_confirmed %} Boolean flag indicating if the user confirmed their existing information (all fields remained the same compared to previous record). {% enddocs %}
{% docs column__has_modified %} Boolean flag indicating if the user modified any of their information (at least one field changed compared to previous record). {% enddocs %}
{% docs column__has_modified_activity %} Boolean flag indicating if user_activity changed compared to previous record. {% enddocs %}
{% docs column__has_modified_address %} Boolean flag indicating if user address changed compared to previous record (normalized comparison). {% enddocs %}
{% docs column__has_modified_city %} Boolean flag indicating if user city changed compared to previous record. {% enddocs %}
{% docs column__has_modified_postal_code %} Boolean flag indicating if user postal code changed compared to previous record. {% enddocs %}
{% docs column__user_address_month %} First day of the month the address applies to (state at the end of that month). {% enddocs %}
{% docs column__user_address_declared_at %} When the address that applies to this month was declared (profile completion or profile modification). {% enddocs %}
{% docs column__user_postal_code_department_code %} Department code derived from the declared postal code (postal_code_to_department_code macro, overseas collectivities and Corsica included). {% enddocs %}
{% docs column__user_full_address %} Address string sent to the geocoding job, built with the user_full_address macro from the address, postal code and city. Key of the geocode of an address version. {% enddocs %}
{% docs column__user_geocode_longitude %} Longitude returned by the geocoder for this address string. {% enddocs %}
{% docs column__user_geocode_latitude %} Latitude returned by the geocoder for this address string. {% enddocs %}
{% docs column__user_address_geocode_updated_at %} When the geocoding job produced this result. {% enddocs %}
{% docs column__is_email_deleted %}
Indicates whether the user's email address has been anonymized following an account deletion (matching the `{user_id}@email.supprime` pattern).
{% enddocs %}
{% docs column__user_identity_hash %}
SHA-256 hash of the concatenated and normalized user's first name, last name, and date of birth, used to detect duplicate accounts without exposing raw personally identifiable information (PII).
{% enddocs %}
