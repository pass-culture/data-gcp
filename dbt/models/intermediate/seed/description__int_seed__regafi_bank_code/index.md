The `int_seed__regafi_bank_code` table maps each French interbank code (code banque, characters 5 to 9 of a French or Monegasque IBAN) to the legal entity that holds it in the [Banque de France REGAFI register](https://www.regafi.fr), loaded from the `regafi_financial_entities` seed (legal entities only). One row per bank code. Join it to `applicative_database_bank_account.iban_bank_code` to know the bank and its category (credit institution, payment institution, e-money institution...) without the IBAN.

## Table description

| name                       | data_type | description                                                                                                                                   |
| -------------------------- | --------- | --------------------------------------------------------------------------------------------------------------------------------------------- |
| bank_code                  | STRING    | French interbank code (code banque, CIB): characters 5 to 9 of a French or Monegasque IBAN.                                                   |
| regafi_entity_id           | STRING    | Identifier of the financial entity in the REGAFI register.                                                                                    |
| bank_name                  | STRING    | Legal name of the financial entity holding the bank code.                                                                                     |
| bank_trade_names           | STRING    | Trade names of the financial entity, as listed in REGAFI.                                                                                     |
| bank_acronym               | STRING    | Acronym of the financial entity, as listed in REGAFI.                                                                                         |
| bank_siren                 | STRING    | SIREN of the financial entity.                                                                                                                |
| bank_lei                   | STRING    | Legal Entity Identifier (LEI) of the financial entity.                                                                                        |
| bank_category              | STRING    | REGAFI category of the financial entity (credit institution, payment institution, e-money institution...); pipe-separated when several apply. |
| bank_entity_type           | STRING    | REGAFI entity type of the financial entity.                                                                                                   |
| bank_legal_form            | STRING    | Legal form of the financial entity.                                                                                                           |
| bank_country               | STRING    | Country of the financial entity.                                                                                                              |
| bank_supervisory_authority | STRING    | Name of the authority supervising the financial entity.                                                                                       |
| bank_situations            | STRING    | Authorisation situations of the financial entity, derived from its REGAFI authorisations.                                                     |
