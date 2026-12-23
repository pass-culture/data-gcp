---
title: REGAFI bank code
description: Description of the `int_seed__regafi_bank_code` table.
---

{% docs description__int_seed__regafi_bank_code %}

The `int_seed__regafi_bank_code` table maps each French interbank code (code banque, characters 5 to 9 of a French or Monegasque IBAN) to the legal entity that holds it in the [Banque de France REGAFI register](https://www.regafi.fr), loaded from the `regafi_financial_entities` seed (legal entities only).
One row per bank code. Join it to `applicative_database_bank_account.iban_bank_code` to know the bank and its category (credit institution, payment institution, e-money institution...) without the IBAN.

{% enddocs %}

## Table description

{% docs table__int_seed__regafi_bank_code %}{% enddocs %}
