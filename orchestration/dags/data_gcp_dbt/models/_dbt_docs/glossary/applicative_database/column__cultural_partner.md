{% docs column__partner_id %} Unique identifier of the partner.{% enddocs %}
{% docs column__cultural_partner_partner_id %} Unique identifier of the cultural partner: the identifier of its venue (equal to venue_id). {% enddocs %}
{% docs column__partner_creation_date %}Creation date of the cultural partner (offerer or venue).{% enddocs %}
{% docs column__partner_was_registered_last_year %}Boolean for analytical purpose. On year between registration of partner (creation of the venue or the offerer) and current date.  {% enddocs %}
{% docs column__partner_name %}Name of the cultural partner.{% enddocs %}
{% docs column__partner_academy_name %}Name of the academy associated with the cultural partner.{% enddocs %}
{% docs column__partner_region_name %}Name of the region where the cultural partner is located.{% enddocs %}
{% docs column__partner_region_code %}Code of the region where the cultural partner is located.{% enddocs %}
{% docs column__partner_department_code %}Code of the department where the cultural partner is located.{% enddocs %}
{% docs column__partner_department_name %}Name of the department where the cultural partner is located.{% enddocs %}
{% docs column__partner_postal_code %}Postal code of the cultural partner's location.{% enddocs %}
{% docs column__partner_type %}Type of the cultural partner, derived from venue type or venue/offerer tags.{% enddocs %}
{% docs column__partner_type_origin %}Origin of the partner type, indicating whether it is derived from venue types, venue tags or offerer tags. {% enddocs %}
{% docs column__partner_status %}Status of the cultural partner, indicating whether it is a (permanent) venue or an offerer (without permanent venue).{% enddocs %}
{% docs column__partner_cultural_sector %}Cultural sector associated with the partner type.{% enddocs %}
{% docs column__partner_epci %} name of the EPCI where the cultural partner is located.{% enddocs %}
{% docs column__partner_city %} Name of the city where the cultural partner is located, at the arrondissement level for Paris, Lyon and Marseille (e.g. `Paris 1er Arrondissement`). {% enddocs %}
{% docs column__partner_epci_code %} Code of the EPCI where the cultural partner is located.{% enddocs %}
{% docs column__partner_city_code %} INSEE code of the city where the cultural partner is located, at the arrondissement level for Paris, Lyon and Marseille (e.g. `75101`). {% enddocs %}
{% docs column__partner_municipality_code %} INSEE code of the municipality (commune) where the cultural partner is located: the parent municipality for the arrondissements of Paris, Lyon and Marseille (`75056`, `69123`, `13055`), the same as `partner_city_code` everywhere else. {% enddocs %}
{% docs column__partner_municipality_label %} Name of the municipality (commune) of `partner_municipality_code` (e.g. `Paris` for every Paris arrondissement). {% enddocs %}
{% docs column__cultural_partner_is_in_qpv %}Boolean. Indicates whether the cultural partner's geocoded address is in a QPV (Quartier Prioritaire de la Ville); null if the address is not geocoded.{% enddocs %}
{% docs column__partner_qpv_code %}Code of the QPV containing the cultural partner's geocoded address, null otherwise.{% enddocs %}
{% docs column__partner_qpv_name %}Name of the QPV containing the cultural partner's geocoded address; `hors QPV` if geocoded outside any QPV; `non localisé` if not geocoded.{% enddocs %}
{% docs column__partner_macro_density_label %}Two-class density of the municipality of the cultural partner, from the INSEE municipal density grid: 'urbain' (levels 1 to 4), 'rural' (levels 5 to 7), or 'non localisé' when the venue cannot be attached to a municipality.{% enddocs %}
{% docs column__partner_micro_density_label %}Label of the INSEE municipal density grid (grille communale de densité, 7 levels) of the municipality of the cultural partner; 'non localisé' when not located.{% enddocs %}
{% docs column__partner_type_group %}Partner type of the `get_partner_types` macro (e.g. `cinemas`, `librairies`, `tag_librairies_lir`), not the venue type label: a group can gather several venue types, a venue can belong to several groups, and `tag_*` groups are labelled venues within a type.{% enddocs %}
{% docs column__partner_qpv_municipality %}Municipality (commune) label of the QPV containing the cultural partner, null if the partner is not in a QPV.{% enddocs %}
{% docs column__venue_labels %}Ministry of Culture labels of the venue (venue tags of category 1, e.g. LIR, Cinéma d'art et d'essai, CDN), comma-separated; null when the venue has no label.{% enddocs %}
{% docs column__is_active_individual %}Boolean. True if the venue had a bookable individual offer in the last 365 days.{% enddocs %}
{% docs column__is_active_collective %}Boolean. True if the venue had a bookable collective offer in the last 365 days.{% enddocs %}
{% docs column__is_active_dual_part %}Boolean. True if the venue is active both in individual and in collective.{% enddocs %}
{% docs column__is_partner_type %}Boolean, one column `is_<type>` per partner type of `get_partner_types` (same name as `partner_type` in `exp_vidoc__cultural_partner_activity_by_type`): true if the venue is in that type. `tag_*` types are labels within a type.{% enddocs %}
