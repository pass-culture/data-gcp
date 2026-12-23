# REGAFI bank code Fields Documentation

{% docs column__bank_code %}
French interbank code (code banque, CIB): characters 5 to 9 of a French or Monegasque IBAN.
{% enddocs %}

{% docs column__regafi_entity_id %}
Identifier of the financial entity in the REGAFI register.
{% enddocs %}

{% docs column__bank_name %}
Legal name of the financial entity holding the bank code.
{% enddocs %}

{% docs column__bank_trade_names %}
Trade names of the financial entity, as listed in REGAFI.
{% enddocs %}

{% docs column__bank_acronym %}
Acronym of the financial entity, as listed in REGAFI.
{% enddocs %}

{% docs column__bank_siren %}
SIREN of the financial entity.
{% enddocs %}

{% docs column__bank_lei %}
Legal Entity Identifier (LEI) of the financial entity.
{% enddocs %}

{% docs column__bank_category %}
REGAFI category of the financial entity (credit institution, payment institution, e-money institution...); pipe-separated when several apply.
{% enddocs %}

{% docs column__bank_entity_type %}
REGAFI entity type of the financial entity.
{% enddocs %}

{% docs column__bank_legal_form %}
Legal form of the financial entity.
{% enddocs %}

{% docs column__bank_country %}
Country of the financial entity.
{% enddocs %}

{% docs column__bank_supervisory_authority %}
Name of the authority supervising the financial entity.
{% enddocs %}

{% docs column__bank_situations %}
Authorisation situations of the financial entity, derived from its REGAFI authorisations.
{% enddocs %}
