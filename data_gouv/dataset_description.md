# Recours au passe Culture et diversité des pratiques culturelles des jeunes

<!-- Description du jeu de données à publier sur data.gouv.fr (Markdown). -->

Le passe Culture est un opérateur de l'État chargé d'une mission de service public : démocratiser l'accès à la culture et favoriser la participation active des jeunes à la vie culturelle, dans tous les territoires.

Cette mission comprend le partage de la connaissance sur l'offre et les pratiques culturelles des jeunes. L'Observatoire du passe Culture rassemble les données, études et analyses produites à partir des données de l'application, pour nourrir le débat et la décision publique.

L'Observatoire s'appuie sur une politique d'ouverture des données concertée et progressive. Les indicateurs de suivi de la politique publique, co-construits avec le DEPS (ministère de la Culture), sont mis à jour chaque semestre, aux échelles nationale, régionale et départementale. Ils sont d'abord diffusés sous forme de fiches PDF sur le site de l'Observatoire. Ils sont aussi publiés ici en données ouvertes, pour la transparence de l'action publique et leur réutilisation.

**Échelles communale et intercommunale.** Les indicateurs à l'échelle des communes et des EPCI ne sont pas publiés en données ouvertes : les services des collectivités et des EPCI peuvent en faire la demande en complétant un formulaire dans la rubrique Observatoire du site [pass.culture.fr](https://pass.culture.fr/). Le pôle de la coopération territoriale du passe Culture leur transmet alors par courriel les indicateurs de leur territoire, arrêtés à la fin du mois précédent. Ce partage vise à établir un diagnostic partagé du territoire et à envisager des actions conjointes en direction des acteurs culturels et des jeunes. Ces indicateurs sont soumis aux mêmes règles de secret statistique que les données publiées (voir la section « Protection des données » ci-dessous).

Ce jeu de données porte sur les jeunes bénéficiaires du **volet individuel** du passe Culture (hors temps scolaire), sur le **volet collectif** (temps scolaire, établissements et élèves) et sur les **partenaires culturels**.

## Ressources

| Fichier | Contenu | Granularité |
|---|---|---|
| `beneficiary.csv` | Nombre de bénéficiaires et de bénéficiaires actuels (crédit encore disponible), en stock à la fin de chaque mois | Mois × département × âge × QPV × densité |
| `beneficiary_coverage.csv` | Nombre de bénéficiaires ayant atteint un âge donné (de 16 à 19 ans inclus) sur 12 mois glissants : numérateur du taux de couverture | Mois × département × âge atteint |
| `diversity.csv` | Bénéficiaires dont le crédit a expiré dans le mois, parmi eux ceux ayant réservé dans au moins 3 catégories d'offres (3 ou plus), et montants des crédits octroyés et dépensés | Mois d'expiration × département |
| `diversity_by_category.csv` | Pour chaque catégorie d'offre, bénéficiaires dont le crédit a expiré dans le mois et ayant réservé dans cette catégorie | Mois d'expiration × département × catégorie |
| `beneficiary_booking.csv` | Réservations individuelles utilisées par les jeunes, selon leur territoire de résidence | Mois × département × catégorie |
| `beneficiary_booking_by_isbn.csv` | Les 5 000 livres (ISBN) les plus réservés de chaque trimestre et leur nombre de réservations utilisées, France entière | Trimestre × ISBN |
| `cultural_partner_activity.csv` | Partenaires culturels actifs (365 derniers jours) et activés (cumul), par type d'offre | Mois × département du partenaire |
| `cultural_partner_activity_by_type.csv` | Partenaires culturels actifs par type de partenaire (cinéma, librairie, musée…) | Mois × type × département du partenaire |
| `cultural_partner_booking_individual.csv` | Réservations individuelles reçues par les partenaires culturels et chiffre d'affaires | Mois × territoire du partenaire (département, région, France) |
| `cultural_partner_booking_collective.csv` | Réservations collectives reçues par les partenaires culturels et montants | Mois × territoire du partenaire (département, région, France) |
| `institution_activity.csv` | Établissements scolaires crédités et ayant réservé, crédit octroyé et dépensé depuis le début de l'année scolaire | Mois × département de l'établissement |
| `institution_booking_collective.csv` | Réservations collectives des établissements scolaires et montants | Mois × département de l'établissement |
| `institution_booking_collective_by_domain.csv` | Mêmes réservations par domaine artistique et culturel | Mois × domaine × département de l'établissement |
| `institution_booking_collective_by_format.csv` | Mêmes réservations par format d'offre | Mois × format × département de l'établissement |
| `student_coverage.csv` | Élèves ayant participé à au moins une action collective depuis le début de l'année scolaire | Mois × département de l'établissement |

Chaque ressource est décrite par un schéma de données (Table Schema) qui définit chaque colonne : voir l'onglet « Schéma » de la ressource ou le [dépôt du code](https://github.com/pass-culture/data-gcp/tree/master/data_gouv).

Les fichiers sont au format CSV (UTF-8, séparateur virgule). Les dates sont au format AAAA-MM-JJ (premier jour du mois ou du trimestre). Les codes région et département sont les codes INSEE du Code officiel géographique. Une cellule vide signifie « non renseigné » (par exemple un bénéficiaire dont l'adresse n'a pas pu être localisée) ou « masqué » (secret statistique ou petit effectif, signalé par la colonne `is_statistic_secret`), jamais zéro.

## Indicateurs

**Taux de couverture.** Nombre de jeunes bénéficiaires ayant atteint un âge donné sur 12 mois (`beneficiary_coverage.csv`), divisé par le nombre total de jeunes ayant atteint cet âge sur la même période et le même territoire, estimé par l'INSEE. Par exemple, la couverture « 18+ » correspond aux bénéficiaires ayant eu 19 ans au cours des 12 derniers mois, divisés par l'ensemble des jeunes ayant eu 19 ans en France sur la même période. Les estimations de population de l'INSEE ne sont pas republiées ici : elles sont diffusées par l'INSEE et le [code du calcul](https://github.com/pass-culture/data-insee-population) est public.

**Bénéficiaires et bénéficiaires actuels.** Un *bénéficiaire* est un jeune ayant créé son compte et débloqué son crédit individuel, qu'il ait ou non réservé et dépensé son crédit. Les jeunes de 15 et 16 ans inscrits depuis mars 2025, qui n'ont accès qu'aux offres gratuites sans crédit, ne sont pas comptés. Un *bénéficiaire actuel* dispose encore de crédit et n'a pas atteint l'âge limite d'utilisation (veille de ses 21 ans) : c'est un stock, une photo à la fin du mois, et non un flux.

**Diversité des usages.** Part des bénéficiaires ayant réservé dans au moins 3 catégories d'offres distinctes à l'expiration de leur crédit (`total_3plus_category_booked_beneficiaries / total_expired_deposit_beneficiaries`), et part ayant réservé dans chaque catégorie (`diversity_by_category.csv`, même dénominateur). Seuls les bénéficiaires dont le dernier crédit est un crédit 18 ans (avant mars 2025) ou 17-18 ans (depuis mars 2025) sont pris en compte. Les catégories sont celles renseignées par le partenaire culturel lors de la création de l'offre.

**Part de crédit dépensée.** Montant dépensé divisé par le montant octroyé, pour les bénéficiaires dont le crédit a expiré (`diversity.csv`). Montant moyen par bénéficiaire : diviser par `total_beneficiaries_with_amount`. Additionner les lignes avant de diviser.

**Réservations individuelles.** Deux lectures à ne pas confondre : selon le lieu de **résidence du jeune** (`beneficiary_booking.csv`, pratiques des jeunes du territoire) ou selon le territoire du **partenaire culturel** (`cultural_partner_booking_individual.csv`, retombées pour les acteurs culturels). La seconde ne compte que les réservations déjà intégrées à un remboursement : les totaux diffèrent légèrement.

**Livres les plus réservés.** Pour chaque trimestre, les 5 000 livres ayant le plus de réservations individuelles utilisées, tous lieux de vente confondus (`beneficiary_booking_by_isbn.csv`). Un livre est identifié par son ISBN à 13 chiffres : deux éditions d'une même œuvre ont deux ISBN et sont comptées séparément. Les réservations sans ISBN valide (abonnements, festivals, offres saisies sans code) ne sont pas prises en compte : environ 2 % des réservations de livres en 2022, moins de 1 % depuis 2025. Ce fichier ne donne pas le total des réservations de livres, qui se lit dans `beneficiary_booking.csv` (catégorie `LIVRE`). Un livre absent d'un trimestre n'est pas dans les 5 000 premiers : cela ne signifie pas zéro réservation.

**Partenaires culturels actifs et activés.** Un partenaire culturel est un lieu. Il est *actif* s'il a eu au moins une offre réservable au cours des 365 derniers jours, *activé* s'il en a eu au moins une depuis juin 2022.

**Établissements scolaires participants.** Part des établissements crédités ayant fait au moins une réservation collective depuis le début de l'année scolaire (`total_engaged_institutions / total_institutions`). Part de crédit consommée : `cumulative_amount_spent / total_deposit`. Lire le mois d'août pour le bilan d'une année scolaire.

**Élèves participants.** Nombre d'élèves ayant participé à au moins une action d'éducation artistique et culturelle depuis le début de l'année scolaire. Le nombre total d'élèves éligibles, qui relève du ministère de l'Éducation nationale, n'est pas republié.

## Protection des données (secret statistique)

Le passe Culture respecte le secret statistique : aucune donnée publiée ne doit permettre d'identifier un jeune ni de révéler le chiffre d'affaires d'un partenaire culturel.

**Bénéficiaires** (`beneficiary.csv`, `beneficiary_coverage.csv`, `diversity.csv`, `diversity_by_category.csv`). Les effectifs sont protégés par la **méthode des clés aléatoires** (Cell Key Method), utilisée par l'INSEE et recommandée par Eurostat : un bruit est injecté dans toutes les cases à partir d'une clé aléatoire attachée à chaque individu. Les petits effectifs sont légèrement modifiés, tandis que les grands effectifs et les totaux restent quasiment exacts.

- Une valeur publiée vaut toujours 0 ou au moins 5 : aucun effectif de 1 à 4 (bornes incluses) n'est publié.
- Les lignes dont tous les effectifs valent 0 après perturbation ne sont pas publiées : une combinaison absente (mois, territoire, âge, catégorie…) correspond à 0 ou à un très petit effectif. Les totaux n'en sont pas modifiés.
- Le bruit est au maximum de ±5 en valeur absolue (borne incluse : un effectif peut être modifié de -5 à +5) et de moyenne nulle : il se compense quand on additionne des lignes.
- **Additionner les lignes (département, région, trimestre, année) avant de calculer un taux.** Un taux calculé sur une seule petite ligne peut être fortement bruité.
- La somme des lignes d'un département ne correspond pas exactement à un total qui serait perturbé directement.

**Montants à l'expiration du crédit** (`diversity.csv`). Les montants ne sont pas bruités. Ils sont publiés au département uniquement, sans les groupes de moins de 5 bénéficiaires.

**Réservations par territoire de résidence** (`beneficiary_booking.csv`). Les réservations ne sont pas bruitées. Les très petits effectifs (moins de 5 jeunes d'un même type de territoire ayant réservé dans la catégorie depuis janvier 2022) sont laissés hors des sommes : ils représentent une part négligeable des totaux. Une combinaison absente correspond à zéro ou à un très petit effectif.

**Livres les plus réservés** (`beneficiary_booking_by_isbn.csv`). Les réservations ne sont pas bruitées. Seuls les 5 000 premiers livres de chaque trimestre sont publiés, sans découpage géographique, et jamais un livre réservé par moins de 5 jeunes dans le trimestre.

**Partenaires culturels et retombées économiques** (`cultural_partner_booking_individual.csv`, `cultural_partner_booking_collective.csv`). Pour préserver la confidentialité commerciale, aucune donnée n'est publiée pour une zone géographique qui, sur les 6 ou 48 derniers mois, compte strictement moins de trois partenaires culturels actifs (0, 1 ou 2 partenaires ; avec exactement 3 partenaires, ce seuil est respecté), ou dans laquelle un partenaire concentre strictement plus de 85 % du chiffre d'affaires local. Une zone peut aussi être masquée par **secret secondaire**, pour empêcher de retrouver par soustraction la valeur d'une zone voisine (par exemple, dans un EPCI de cinq communes dont une seule est sous secret, publier le total de l'EPCI et les quatre autres communes révélerait la valeur masquée). Un territoire masqué l'est sur tous les mois et dans les deux fichiers. Ces règles s'appliquent aux communes, EPCI, départements et régions (en pratique, seules des régions d'outre-mer formées d'un seul département sont concernées) ; le niveau national n'est jamais masqué. Chaque niveau se lit sur ses propres lignes : la somme des départements ne donne pas la région, car les départements masqués manqueraient. Le nombre de partenaires culturels n'est pas soumis à ce secret.

Contrairement aux effectifs de bénéficiaires, qui sont **brouillés** mais toujours publiés, ces données sont **masquées** : la valeur n'est pas diffusée. Un brouillage devrait être proportionnel au chiffre d'affaires, ce qui introduirait des erreurs importantes sur les montants élevés et fausserait les totaux obtenus par addition des territoires.

**Fiches et rapports territoriaux.** Dans les fiches PDF de l'Observatoire et les rapports transmis aux collectivités, une valeur masquée est remplacée par « - » avec la mention « Données non disponibles (secret statistique) ». Cette mention couvre aussi les indicateurs non significatifs, masqués lorsqu'ils portent sur trop peu de jeunes : par exemple, les réservations et montants dépensés lorsque moins de 5 bénéficiaires du territoire ont réservé, ou la répartition des réservations par catégorie lorsque moins de 20 bénéficiaires ont réservé. Les indicateurs du volet collectif (établissements scolaires et élèves, données agrégées) ne sont pas soumis au secret : un 0 signifie qu'aucun établissement du territoire n'a reçu de crédit, souvent faute de collège ou de lycée.

Détail de la méthode : [secret statistique](https://pass-culture.github.io/data-gcp/dbt/references/statistical_confidentiality/) (en anglais).

## Biais de lecture fréquents

- **Un taux de couverture dépasse 100 %.** Ce n'est pas une erreur : le numérateur repose sur l'adresse déclarée dans l'application, le dénominateur sur le lieu de résidence au recensement. Dans les territoires universitaires, le taux est souvent sous-estimé à 19 ans (adresse parentale non mise à jour) ; l'inverse s'observe dans les territoires ruraux ou d'origine.
- **Le taux de couverture croît avec l'âge.** Les inscriptions se cumulent : plus un jeune est âgé, plus il a eu d'occasions d'activer son crédit.
- **Les courbes des plus jeunes chutent en 2025-2026.** Depuis la réforme de mars 2025, les 15-16 ans n'ont plus de crédit individuel (offres gratuites uniquement) et le crédit à 17 ans est réduit : leur couverture tend vers 0, non par désintérêt mais parce qu'ils ne sont plus éligibles au crédit.
- **Les indicateurs à expiration du crédit bougent beaucoup d'avril 2025 à février 2026.** La validité du crédit est passée d'une durée de 2 ans à une date limite fixe (veille des 21 ans) : peu de crédits expirent sur cette période, sur une population non représentative (inscriptions tardives). À analyser avec prudence.
- **Mai 2023 se distingue dans les indicateurs à expiration du crédit.** C'est un mois partiel : les premiers crédits de la généralisation, octroyés à partir du 21 mai 2021, expirent à partir du 21 mai 2023. Les effectifs sont plus faibles et la part de bénéficiaires ayant diversifié leurs pratiques plus élevée que les mois suivants.
- **Une région a beaucoup de bénéficiaires actuels.** C'est un volume, qui suit surtout le poids démographique du territoire. Pour comparer l'adoption du dispositif entre territoires, utiliser le taux de couverture.
- **La somme des parts par catégorie dépasse 100 %.** Un même bénéficiaire peut réserver dans plusieurs catégories : chaque catégorie se lit indépendamment.
- **La somme des domaines ou des formats dépasse le total des réservations collectives.** Une offre peut avoir plusieurs domaines et plusieurs formats : elle compte dans chacun. Le total est dans `institution_booking_collective.csv`.
- **La somme des types de partenaires dépasse le nombre de partenaires.** Un partenaire peut relever de plusieurs types.
- **Le nombre d'élèves participants augmente fortement en 2023-2024.** Les classes de 6e et de 5e sont éligibles depuis la rentrée 2023.
- **La part d'établissements participants repart de zéro chaque septembre.** Les chiffres sont cumulés depuis le début de l'année scolaire.
- **QPV et ruralité.** Ils sont calculés à partir de l'adresse déclarée à l'inscription, qui peut différer du lieu de résidence effectif (domicile parental pendant les études). Repères nationaux : environ 9,4 % des 15-24 ans résident en QPV, environ 31 % des 15-18 ans en zone rurale.

## Lexique

- **Crédit** : dotation octroyée à un bénéficiaire. 2019-2021 : 500 € à 18 ans (24 mois). Mai 2021 à février 2025 : 300 € à 18 ans (24 mois) ; 20 € à 15 ans, 30 € à 16 et 17 ans. Depuis mars 2025 : 150 € à 18 ans et 50 € à 17 ans (cumulables, valables jusqu'à la veille des 21 ans), plus une bonification de 50 € à 18 ans sous condition de ressources ou en situation de handicap, mise en œuvre depuis le 2 septembre 2026 et attribuée rétroactivement à compter du 1er mars 2025.
- **Expiration** : au bout de 2 ans pour les crédits 18 ans antérieurs à mars 2025 ; à la veille des 21 ans pour les crédits 17-18 ans depuis mars 2025.
- **Volet collectif** : crédit attribué aux établissements scolaires pour des sorties et actions d'éducation artistique et culturelle en classe.
- **Année scolaire** : de septembre à août.
- **QPV** : quartier prioritaire de la politique de la ville.
- **Densité** : grille communale de densité de l'INSEE (7 niveaux, regroupés en « urbain » pour les niveaux 1 à 4 inclus et « rural » pour les niveaux 5 à 7 inclus).
- **Catégorie d'offre** : catégorie renseignée par le partenaire culturel lors de la création de l'offre sur le portail passe Culture.

## Mise à jour et source

Les données proviennent de l'entrepôt de données de l'opérateur passe Culture, alimenté par les données applicatives (inscriptions, crédits, réservations). Le jeu de données est mis à jour chaque semestre, avec les données jusqu'à fin juin et fin décembre. Les séries commencent en mai 2021, date de la généralisation du volet individuel à 18 ans (la phase d'expérimentation de 2019 à 2021 n'est pas publiée) ; les indicateurs à l'expiration du crédit (`diversity.csv`, `diversity_by_category.csv`) commencent en mai 2023, avec l'expiration des premiers crédits octroyés depuis la généralisation. Les réservations commencent en janvier 2022, le nombre de partenaires culturels en juin 2023 (premier mois disposant de 365 jours d'historique) et les fichiers sur les établissements scolaires et les élèves en septembre 2022. Ces derniers ne contiennent que des années scolaires terminées : une année scolaire est ajoutée à la mise à jour de janvier. Le code de production des données est public : [pass-culture/data-gcp](https://github.com/pass-culture/data-gcp/tree/master/orchestration/dags/data_gcp_dbt/models/export/data_gouv).

Producteur : passe Culture, Pôle données.

Contact : pour toute question sur ce jeu de données, écrire à [donnees@passculture.app](mailto:donnees@passculture.app).
