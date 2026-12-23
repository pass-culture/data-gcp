{{ config(**custom_table_config()) }}

-- One row per French interbank code (code banque, characters 5 to 9 of a French IBAN),
-- with the REGAFI legal entity that holds it. Join on raw bank_account.iban_bank_code.
select
    bank_code,
    entity.id_referentiel as regafi_entity_id,
    entity.denomination as bank_name,
    entity.nom_commerciaux as bank_trade_names,
    entity.sigle as bank_acronym,
    entity.siren as bank_siren,
    entity.lei as bank_lei,
    entity.categorie as bank_category,
    entity.type_entite as bank_entity_type,
    entity.forme_juridique as bank_legal_form,
    entity.pays as bank_country,
    entity.libelle_autorite_surveillance as bank_supervisory_authority,
    entity.situations as bank_situations
from
    {{ source("seed", "regafi_financial_entities") }} as entity,
    unnest(split(entity.cib_codes, "|")) as bank_code
where bank_code != ""
