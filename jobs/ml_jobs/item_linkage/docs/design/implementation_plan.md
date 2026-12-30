# Item linkage : plan d'implémentation

Ce plan fait passer `item_linkage` d'un job à base de scripts à un pipeline modulaire. Ce pipeline enchaîne
plusieurs workflows de linkage (product, EAN group, offer cluster), garde un `item_id` stable d'un run à l'autre,
peut tourner en mode incrémental, et peut s'étendre par catégorie et à des niveaux au-dessus de l'item (par exemple
une œuvre de livre, `book-work`).

Le travail est découpé en petites étapes, mergeables chacune seule. Seule l'étape 1 change les résultats ; les
étapes 2 et 3 doivent donner le même `item_offer_mapping` qu'avant.

Contexte sur le flow actuel : le [README](../../README.md) du job et les pages de `docs/`.

Pour les agents : chaque étape se fait avec le skill `item-linkage-plan` (périmètre, invariants, contrôles), et se
vérifie avec `item-linkage-mapping-check` (comparaison d'`item_offer_mapping` avant et après un run en dev/stg).

---

## 1. Pourquoi

| Problème aujourd'hui | Effet | Corrigé à |
|---|---|---|
| Les offres liées à un produit étaient exclues des candidats du run suivant, alors que le mapping ne contenait que les liens du run courant | les liens produit ML étaient perdus un run sur deux, et l'`item_id` basculait | étape 1 (PR #6127) |
| Une offre ex-aequo entre plusieurs produits garde une ligne par produit. dbt `int_applicative__offer_item_id` en choisit ensuite une via un `row_number()` sur des lignes qui ont toutes le même `offer_updated_date` | le produit retenu n'est pas garanti et peut changer d'un run dbt à l'autre | étape 1 |
| Le workflow est choisi par des `if linkage_type == "product" / "offer"` dans chaque script (`prepare_tables.filter_candidates`, `link_items.setup_matching`) | ajouter le linkage EAN demanderait une troisième branche dans chaque étape | étapes 2–3 |
| Sept scripts à la racine (plus `constants.py`), logique et CLI mélangées | ne suit pas `jobs/ml_jobs/AGENTS.md` (`main.py` → `cli/` → `src/`), difficile à tester et à étendre | étape 2 |
| La doc mélange concepts, pipeline détaillé, exploitation et roadmap dans le README et `linkage_flow.md`, avec des doublons (vue d'ensemble, workflows, sorties, seuils) | difficile de savoir où lire et où mettre à jour ; les doublons divergent | étape 3 |
| Chaque run recalcule tous les clusters | des runs plus coûteux que nécessaire. Les clusters ne peuvent pas être conservés, car des membres conservés ne pourraient pas accueillir de nouvelles copies d'une œuvre | étape 5 |
| Deux règles choisissent l'offre représentative d'un item : `performer desc` dans `linkage_item_sources_data.sql`, et `offer_product_id desc, total_used_individual_bookings desc, offer_creation_date asc` dans dbt `ml_input__item_metadata` | un même item peut être représenté par des offres différentes dans le linkage et en aval | suite |

---

## 2. Principes

- **Petites étapes.** Chaque étape est une PR, mergée seule. Les étapes de refactoring ne changent pas les résultats.
- **`src/` découpé par étape, `workflows/` par cas d'usage.** Les étapes portent la logique. Un workflow compose
  seulement les étapes dont il a besoin (l'EAN n'a pas besoin de retrieval : la clé est exacte).
- **Le DAG et le job ne partagent que des noms et des chemins GCS.** Airflow ne déploie pas le code du job, et le job
  est un projet uv à part qui tourne sur une VM. C'est le pattern du DAG `item_embedding`
  (`AVAILABLE_VECTORS` + `configs/<name>.yaml` + `--config-file-name`).
- **Un seul contrat de sortie pour tous les workflows**, pour pouvoir les enchaîner et les fusionner de façon
  générique.
- **De la config plutôt que du code.** Ce que fait un workflow (sous-catégories, seuils, règles d'id) est dans un YAML
  par workflow, pas dans des branches `if`.
- **Pas de module vide.** Un module prévu est décrit dans la docstring de son package tant qu'il n'y a pas de code.
- **Le repo est la source de vérité de la doc.** Pas de lien vers Notion. Le repo est public : pas de données
  personnelles ni de détails internes dans la doc. Une page par question d'un lecteur, chaque fait à un seul endroit,
  et les seuils et paramètres restent dans le code (`src/constants.py`, puis les YAML) : la doc y renvoie sans les
  recopier.
- **Ce qu'on relie et à quoi on le relie sont explicites.** Chaque workflow déclare ses `candidates` (ce qu'on relie :
  offres, items) et ses `targets` (à quoi on le relie : produits, groupes existants, les candidats eux-mêmes). Le mode
  incrémental, les niveaux et les nouveaux workflows ne changent que ces deux ensembles.
- **Des niveaux dès le départ.** Les configs portent `level` et `candidates.type` dès l'étape 3, même s'il n'y a que
  `level: item`. Ajouter un niveau `work` plus tard se fait alors avec des configs et des modules, sans refactoring.

---

## 3. Objectifs du trimestre et choix du layout

> Les objectifs ci-dessous sont ceux qui ressortent des discussions sur le linkage. À adapter aux objectifs validés
> du trimestre.

### Objectifs

| # | Objectif | Pourquoi c'est important |
|---|---|---|
| O1 | **`item_id` stable** d'un run à l'autre | l'`item_id` est la clé de la recommandation, des embeddings (`all_items_offer_names_128` est indexé par `item_id`), des données d'entraînement et des analytics. Un `item_id` qui bascule invalide tout ce qui est calculé dessus |
| O2 | **Linkage EAN** | relier les offres qui partagent un EAN, de façon exacte et peu coûteuse, sans retrieval sémantique |
| O3 | **Linkage incrémental** | réduire le coût des runs, et permettre aux nouvelles copies d'une œuvre de rejoindre un cluster existant |
| O4 | **Préparer un niveau « œuvre »** (`book-work`) | regrouper les éditions d'un même livre (mêmes auteur et titre…) sans changer le sens de l'`item_id` |
| O5 | **Règles par catégorie** | régler les seuils et les features par catégorie (livres, musique, cinéma…) sans dupliquer de code |

### Ce que le layout apporte à chaque objectif

| Objectif | Sans le layout (aujourd'hui) | Avec le layout cible |
|---|---|---|
| O1 | des corrections dispersées dans le SQL et les scripts | `identity/ids.py` regroupe toutes les règles d'id (ancre, départage, réutilisation), et le contrat de sortie commun rend `build_mapping.sql` générique |
| O2 | une troisième branche `if linkage_type == "ean"` dans chaque script | un YAML + une méthode de matching exacte + `group_by_key`, sans toucher aux workflows existants |
| O3 | un mode incrémental à coder dans chaque script | `candidates.scope: delta` et `targets: [..., existing_groups]`, construits en SQL ; le job ne change que dans `identity/ids.py` |
| O4 | impossible sans tout reprendre : le modèle n'a qu'un niveau (offre → item) | les étapes sont réutilisées sur des items au lieu d'offres. Il suffit de `level`, de `candidates.type: items`, d'une deuxième table de mapping et de `identity/representative.py` |
| O5 | des constantes globales (`MATCHING_FEATURES[linkage_type]`) et des `if` | un workflow par catégorie, et un registre de features dans `preprocessing/` |

### Pourquoi maintenant

- **Chaque objectif touche les mêmes branches `if linkage_type == ...`.** Sans réorganisation, O2, O3, O4 et O5
  ajoutent chacun une couche de cas particuliers dans tous les scripts. Le coût de la réorganisation est payé une
  fois, et chaque objectif suivant coûte moins.
- **Le risque est faible.** Les étapes 2 et 3 ne changent pas les résultats, et on le vérifie en comparant
  `item_offer_mapping` avant et après.
- **Un seul refactoring.** En prévoyant `level` et `candidates` / `targets` dès l'étape 3, le niveau `work` (O4) ne demande pas de
  deuxième refactoring.
- **O1 est un prérequis aux autres.** Les liens EAN, incrémentaux ou œuvre n'ont d'intérêt que si les `item_id` sous
  eux sont stables. C'est pourquoi l'étape 1 passe en premier.

### Ce qui n'est pas visé ce trimestre

- Le niveau `work` **en production** : l'objectif est de le préparer (structure, premiers essais, labels), pas de le
  livrer aux consommateurs en aval.
- Le déplacement de la règle d'offre représentative des bookings dans le job : ces règles restent dans dbt.

---

## 4. Roadmap

| Étape | Contenu | Résultats changés ? | Taille |
|---|---|---|---|
| 1 | Job idempotent (PR #6127, en review ; reste la vérification en dev/stg) | oui : `item_id` stable | petite |
| 2 | Réorganisation du code en `main.py` + `cli/` + `src/` (code fait ; reste la vérification en dev) | non | 1–2 jours, surtout des runs de test |
| 3 | `workflows/` + configs YAML pour `product` et `offer_cluster`, refonte de la doc | non | moyenne |
| 4 | Linkage EAN comme nouveau workflow | oui : nouveaux liens | moyenne |
| 5 | Mode incrémental (`link_mode`) | oui : moins de recalculs, les clusters peuvent grandir | moyenne à grande |
| 6 | Niveau `work` (`book-work`) | oui : nouvelle table `item_work_mapping`, `item_id` inchangé | grande |
| — | Suite : une seule règle d'offre représentative | oui : métadonnées | petite |
| — | Aparté : retrieval reproductible (recherche exacte) | oui : plus de paires trouvées, liens stables d'un run à l'autre | petite à moyenne, après un benchmark |

Les étapes 4 et 5 sont indépendantes et peuvent se faire dans n'importe quel ordre. L'étape 6 a besoin de
`identity/representative.py`, donc de la suite sur l'offre représentative.

### Étape 1 : job idempotent (PR #6127)

**Objectif :** l'`item_id` reste le même d'un run à l'autre quand rien n'a changé.

**État : fait dans la PR #6127, en review.** Il ne reste que la vérification ci-dessous.

Contenu de la PR :
- `item_offer_mapping` a une ligne par offre, avec `link_method`, `linked_at` et `has_product_tie`.
- `prepare_linkage_tables` crée la table et ses colonnes si elles manquent.
- Les offres déjà liées restent candidates, sauf si leur `link_method` est dans le param du DAG
  `preserved_link_methods` (défaut `["product_linkage"]`). Les lignes conservées sont recopiées telles quelles.
- **Liens recopiés revalidés.** `linkage_preserved_links.sql` écrit une fois par run
  `tmp_<env>.<ts>_preserved_links` : un lien est gardé si l'offre est encore dans `global_offer` sans
  `offer_product_id` ni série d'événements, et si son produit a encore un produit backend. La requête des candidats et
  `build_mapping.sql` lisent cette même table, donc elles sont toujours d'accord, même si dbt reconstruit
  `global_offer` pendant le run.
  - Ce contrôle est **volontairement plus large** que les sources du workflow produit : il ne demande ni embedding ni
    sous-catégorie synchro. Avec un filtre sur l'embedding, un DAG d'embeddings en retard ferait perdre leur lien aux
    offres pendant un run, car elles seraient jointes au même embedding manquant en tant que candidates.
- **Départage des ex-aequo produit**, dans `link_items.py` (`resolve_product_ties`) : voir la
  [section 10](#10-identity--ids-et-offre-représentative). Le param du DAG `recompute_product_ties` relance le
  départage sur les seules offres `has_product_tie`. Le commentaire de `build_mapping.sql` est corrigé : le choix de
  dbt n'était pas garanti.
- **`linked_at`** : date du premier lien à cet `item_id`, gardée quand un lien recalculé garde son `item_id`. Sinon,
  c'est la date du run, `max(logical_date, data_interval_end)`, et non la date courante : un retry ou une tâche
  relancée écrit la même date.
- **`max_active_runs=1`** sur le DAG : chaque run lit la sortie du run précédent, et les tables sandbox sont partagées.
- **Limites documentées** dans `linkage_flow.md` :
  - l'embedding est joint sur l'`item_id` actuel de l'offre, donc un run avec `[]` est biaisé vers le lien produit
    existant ;
  - un membre de cluster dont le cluster n'a pas encore d'embedding sort des candidats ;
  - les liens conservés ne sont pas re-matchés : une offre renommée garde son produit jusqu'à un run avec `[]` ;
  - le sens de `linked_at`, avec des exemples des règles du mapping ;
  - si la table tmp des liens conservés a expiré, relancer `import_candidates` ou `export_item_mapping` seul échoue :
    relancer depuis `import_preserved_links`.
- **Métriques :** `evaluate_product_linkage` voit maintenant un produit par candidat au lieu de chaque paire ex-aequo.
  Les métriques produit dans MLflow bougent un peu, et ce n'est pas une régression.

**Jusqu'à l'étape 5, le recalcul complet est manuel.** Rien ne lance de run avec `preserved_link_methods=[]` : il
faut le déclencher à la main après un changement du matching produit, et de temps en temps (par exemple une fois par
mois) pour corriger les liens des offres renommées. L'étape 5 remplace ce param par `link_mode: incremental | full`,
avec un run `full` de contrôle.

**Vérification (à faire) :**
- lancer le DAG deux fois de suite en dev/stg (`test-dag-from-diff`) ;
- compter les offres dont l'`item_id` a changé entre les deux runs (attendu : environ 0) ;
- comparer le nombre de lignes par `link_method`.

### Étape 2 : réorganisation du code, sans changement de résultats

**Objectif :** un layout où chaque nouvelle heuristique ajoute des modules sans déplacer de code.

**État : code fait, empilé sur #6127.** `main.py`, `cli/`, `src/`, commandes du DAG et docs, en trois commits :
déplacement, points d'entrée avec les noms des anciens scripts, puis noms cibles (`preprocess`, `prepare-tables`,
`retrieve build-index`, `retrieve candidates`, `match`, `cluster`, `evaluate`). Mêmes options partout. `cluster` fait
encore graphe + ids : la séparation en `cluster` + `assign-ids` attend l'étape 3. Reste : le run de vérification en dev
(`item-linkage-mapping-check`, attendu « identical »).

- Déplacer le code avec `git mv` (l'historique suit), et passer les imports en `from src.x import ...`.
- Le `@app.command() main(...)` de chaque script part dans `cli/<step>.py`, avec **les mêmes options**.
  Le DAG passe de `python <script>.py` à `python main.py <command>` (13 chaînes `command=`).
- Mettre à jour le `Makefile`, le README (« How to Run »), `linkage_flow.md`, les tests et les imports de
  `streamlits/`.
- Commencer après le merge de #6127 : les deux PR modifient `orchestration/dags/jobs/ml/link_items.py`.
- Ne pas merger pendant un run de `link_items`. La VM récupère le code sur le param `branch` du DAG, donc le DAG et le
  job doivent être livrés ensemble.

**Vérification :**
- `make test` : les mêmes tests passent ;
- `python main.py <command> --help` : les mêmes options qu'avant ;
- `make ruff_check`, les tests d'orchestration, `pre-commit run --files <changed files>` ;
- un run complet en dev avec le même `item_offer_mapping` qu'avant.

### Étape 3 : workflows et configs

**Objectif :** supprimer les branches `if linkage_type == ...`. Chaque workflow devient une config YAML plus une
composition d'étapes.

**État : code et docs faits, une seule PR en commits ordonnés** (docs déplacées, configs, job, DAG, docs mises à jour).
Il reste le run A/B en dev (`item-linkage-mapping-check`, attendu : mapping identique) et le suivi `validate`.
Écarts avec ce qui suit, décidés pendant l'implémentation ([décisions](decisions.md)) :
- **Sélection dans le job :** une étape générique `select` applique les sections `candidates` et `targets` du YAML
  sur la VM, avec les règles de l'ancien `filter_candidates`. Le SQL par workflow (`candidates_offers.sql`,
  `targets_products.sql`) passe à l'étape 5, avec le delta.
- **CLI :** `main.py <step> --workflow <name> --run-path <run>`, sans `--input-path` / `--output-path` : les dossiers
  viennent de `src/workflows/paths.py` (`<run>/<workflow>/<step>`).
- **Étapes :** `select` et `evaluate` sont des étapes du YAML ; `retrieve` est une seule tâche (index puis recherche) ;
  `cluster` (composantes connexes) et `assign_ids` (ancres, départage des produits) sont séparés.
  `product` : `[select, retrieve, match, assign_ids, evaluate]` ;
  `offer_cluster` : `[select, retrieve, match, cluster, assign_ids, evaluate]`.
- **Contrat :** `links` a aussi `has_product_tie` ; `unmatched` n'est écrit que par `match`.
- **Renommages :** `sandbox.linked_offer` devient `linked_offer_cluster`, les tâches du DAG `<workflow>.<step>`, les
  paramètres MLflow suivent le nom du workflow.
- **Placeholders :** `level`, `candidates.type`, `candidates.scope`, `retrieval.method`, `clustering.method`,
  `identity.resolve_reference` et `identity.id_prefix` n'acceptent qu'une valeur et ne sont pas encore lus.
- `targets/self.py` n'existe pas : `self` n'a pas de module (pas de module vide).

- Ajouter `src/workflows/`, `src/config.py` (modèles pydantic, même pattern que `item_embedding/src/config.py`) et
  `configs/workflows/{product,offer_cluster}.yaml`, remplis avec **les valeurs actuelles** de `constants.py`.
- Ajouter `src/candidates/offers.py` et `src/targets/{products,self}.py` : le schéma et le contrat de chaque type
  d'ensemble. Les requêtes SQL actuelles deviennent `candidates_offers.sql` et `targets_products.sql`.
- `prepare_tables.filter_candidates` disparaît : la sélection des candidats passe dans la section `candidates` des
  configs (`subcategories`, `from_unmatched_of`), et le SQL construit l'ensemble.
- Les étapes CLI deviennent génériques :
  `python main.py <step> --workflow <name> --input-path ... --output-path ...`.
- Ajouter le contrat de sortie commun (`links` + `unmatched`, [section 8](#8-contrat-de-sortie-et-mapping-final)).
- Prévoir dès maintenant les clés `level` (`item`) et `candidates.type` (`offers`) dans les configs, et le registre de features
  dans `preprocessing/` ([section 11](#11-extensions--catégories-et-niveaux-work)).
- Le DAG construit un task group par entrée de `LINKAGE_WORKFLOWS` au lieu de task groups écrits à la main.
- Les jointures pandas déclarent leur vraie cardinalité (`validate`). Aujourd'hui `evaluate_matching`,
  `evaluate_matching_by_subcategory` et `filter_candidates` ont `validate="many_to_many"`, qui ne vérifie rien : l'unicité
  des candidats par `item_id` repose sur `all_items_offer_names_128` (une ligne par `item_id`), que le SQL ne garantit
  pas. Vérifier cette unicité en dev, puis passer à `one_to_many` (évaluation) et `one_to_one` (sélection des
  candidats, ou son remplaçant dans `candidates/offers.py`), ou dédupliquer dans le SQL.
- `build_mapping.sql` fusionne les tables `linked_<workflow>` selon la priorité de chaque workflow.

**Documentation.** La doc passe à une arborescence par question de lecteur, avec une page par workflow, en face de
`configs/workflows/<name>.yaml` : ajouter EAN (étape 4) ou `book_work` (étape 6) ajoute une page.

```
item_linkage/
├── README.md                     # point d'entrée (~60 lignes) : ce que fait le job, un schéma, lancer, tester, plan de la doc
└── docs/
    ├── concepts.md               # modèle mental : rappel → précision → identité ; formats d'item_id ; invariants
    ├── pipeline/
    │   ├── overview.md           # schéma de bout en bout, entrées → sorties, ordre des étapes
    │   ├── inputs.md             # sources, candidats, liens conservés (les 3 requêtes SQL)
    │   ├── preprocessing.md      # nettoyage du texte, édition / oeuvre, vecteurs
    │   ├── workflows/
    │   │   ├── product.md        # périmètre, retrieval, matching, départage, non liés
    │   │   └── offer_cluster.md  # périmètre, retrieval, matching, composantes connexes, ancres
    │   ├── mapping.md            # build_mapping : priorités, linked_at, has_product_tie, exemples
    │   └── downstream.md         # dbt int_applicative__offer_item_id → global_offer.item_id
    ├── operations.md             # runbook : tâches du DAG ↔ commandes, params, recettes, premier run, vérification
    ├── limitations.md            # toutes les limites connues, chacune liée à sa page
    ├── development.md            # layout main → cli → src, conventions, tests, contrôles, ajouter un workflow
    └── design/
        ├── decisions.md          # décisions courtes : pourquoi, alternative écartée, date
        └── implementation_plan.md
```

- **D'abord déplacer, ensuite réécrire**, comme pour le code : un commit qui répartit le contenu du README et de
  `linkage_flow.md` dans ces pages sans le réécrire, puis les commits de l'étape 3 qui mettent à jour les pages
  concernées (workflows, configs, CLI `--workflow`).
- Les doublons disparaissent : le schéma de flow reste dans le README, la vue d'ensemble et les sorties vont dans
  `pipeline/overview.md`, les seuils (README « Thresholds & parameters », « Embedding Specification ») vont dans les
  pages de workflow et renvoient aux YAML.
- `operations.md` regroupe ce qui est aujourd'hui dispersé : recalcul complet `[]`, recalcul des ex-aequo, premier run
  après un déploiement, relance après expiration de la table tmp, tâche du DAG → commande → module, vérification avec
  `item-linkage-mapping-check`.
- `design/decisions.md` garde les décisions prises pendant #6127 et sa review : `offer_clustering` non conservable,
  contrôle des liens conservés plus large que les sources, règle de départage, sens de `linked_at` et date du run
  (`max(logical_date, data_interval_end)` plutôt que `ds`). Chaque page où la règle s'applique y renvoie.
- `linkage_flow.md` disparaît, remplacé par ces pages. Les liens qui pointent vers lui (README, `sources.yml`,
  skills) sont mis à jour.

**Vérification :**
- un run complet en dev donne le même `item_offer_mapping` qu'à l'étape 2 ;
- un test vérifie que chaque YAML se charge et que ses `steps` correspondent à la liste du DAG ;
- la doc : aucun lien vers Notion, aucune donnée personnelle, chaque page de `docs/` est atteinte depuis le README, et
  aucun lien interne cassé.

### Étape 4 : linkage EAN

**Objectif :** regrouper les offres qui partagent un EAN, sans retrieval sémantique.

- Ajouter `configs/workflows/ean_group.yaml`, la comparaison sur clé exacte dans `matching/`, et `group_by_key` dans
  `clustering/`.
- Ajouter une entrée dans `LINKAGE_WORKFLOWS`. Rien d'autre ne change.
- À décider à la conception : la position dans la chaîne (proposée : après `product`, avant `offer_cluster`), le
  format d'id, la priorité, et les sous-catégories concernées.
- L'ancre des clusters passe à l'offre la plus complète (`completion_score`), en gardant l'ancre précédente tant
  qu'elle est dans le cluster ([section 10](#10-identity--ids-et-offre-représentative)).

### Étape 5 : mode incrémental

Voir la [section 9](#9-pipeline-incrémental).

### Étape 6 : niveau `work`

**Objectif :** regrouper les éditions d'une même œuvre (par exemple même auteur et titre proche) dans un `work_id`,
sans changer l'`item_id`.

- Ajouter `configs/workflows/book_work.yaml` (`level: work`, `candidates.type: items`, `targets: [self, existing_groups]`),
  et `src/candidates/items.py`.
- Ajouter `identity/representative.py` : une œuvre se construit à partir des métadonnées de chaque item.
- Ajouter les règles de matching `all` / `any` / `none`, la méthode de retrieval `key_blocking` et les contraintes
  cannot-link dans `clustering/`.
- Écrire `item_work_mapping` à partir d'un `build_mapping` de niveau 2.
- Ajouter des labels et des métriques d'évaluation pour le niveau `work`.

Détails : [section 11](#11-extensions--catégories-et-niveaux-work).

### Suite : une seule règle d'offre représentative

Aligner `linkage_item_sources_data.sql` sur dbt `ml_input__item_metadata`, ou lui faire lire ce modèle directement.
Mesurer l'effet d'abord : l'offre source est le texte comparé par Jaro-Winkler. Plus tard, la règle pourra aller dans
`identity/representative.py` si les EAN groups ou les clusters ont besoin de métadonnées construites à partir de
plusieurs offres.

### Aparté : retrieval reproductible

**Constat (A/B de l'étape 3, stg, 2026-12-30).** Deux runs sur exactement les mêmes entrées (export, preprocessing et
sélection identiques), un sur `master` et un sur la branche, donnent des paires ANN différentes, de façon symétrique :
- `product` : 3,48 M paires communes, 123 k seulement dans A, 132 k seulement dans B ; 55 k candidats sur 169 k ont
  d'autres voisins ; 88 % des liens produit identiques (134 712 sur 152 619) ;
- `offer_cluster` : 1,66 M paires communes, 639 k et 616 k propres à chaque run ; 59 % des offres clusterisées
  identiques (50 632 sur 85 745). Les paires propres à un run ont une distance médiane de 0 : l'approximation perd aussi des quasi-doublons.

**Cause.** L'index IVF-PQ de LanceDB est réentraîné à chaque run par un k-means aléatoire, et la borne
`distance_upper_bound` s'applique à des distances approchées. Aucune graine n'est exposée : ni dans `lancedb` 0.29.2
(verrouillé) ni dans 0.42.1, ni par variable d'environnement `LANCE_*`, et le k-means est multi-thread. Conséquences :
- un A/B entre deux runs ne peut pas prouver « identique » : il faut figer le retrieval (rejouer `match`, `cluster`,
  `assign_ids` sur les paires d'un run) ;
- les `item_id` bougent d'une semaine à l'autre sans changement d'entrée, contre l'objectif de stabilité (étape 1).

**Options.**

| Option | Reproductible | Complet (retrouve les paires perdues) | Calcul par run | Changement |
|---|---|---|---|---|
| Recherche exacte, sans index vectoriel | oui | oui | ~35 TFLOP de recherche (ci-dessous), pas d'entraînement | `src/retrieval/` seulement ; index scalaires gardés |
| Centroïdes IVF et codebooks PQ entraînés par le job avec une graine, passés à l'index (`ivf_centroids`, `pq_codebook`) | oui, threads BLAS fixés | non : PQ et `nprobes=5` restent approchés | entraînement < 1 min (échantillonné) | nouvelle dépendance `pylance` ; normaliser (cosine) et entraîner le PQ sur les résidus, comme LanceDB |
| e-means : `create_index(kmeans_algorithm="emeans")` (lance ≥ 16, [lance#11459](https://github.com/lance-format/lance/pull/11459)) | à tester : graine dérivée de `KMeansParams::seed`, fusion des résultats indépendante du nombre de threads ; graine non exposée en Python | non | entraînement ~10× moins d'epochs que Lloyd, déjà négligeable | un paramètre, une fois exposé dans lancedb ([lancedb#5464](https://github.com/lancedb/lancedb/pull/5464), ouvert) ; lance 16 est une RC avec des breaking changes |
| Plus de `nprobes`, `sample_rate` | non | en partie | recherche plus lente | constantes |

**Coût d'entraînement d'un index** (k-means : N × K × d par itération, 50 itérations ; d = 128, PQ = 16 × 256
centroïdes ; débit supposé ~0,5 TFLOP/s sur `n1-standard-32`) :

| | `product` stg (N = 3,08 M, K = 128) | `product` prod (K = 1 500) |
|---|---|---|
| IVF, toutes les données | 5 TFLOP, ~10 s | 59 TFLOP, ~2 min |
| IVF, échantillon (256 points par partition, comme LanceDB) | 0,03 TFLOP | 3,7 TFLOP, < 10 s |
| PQ, toutes les données / échantillon | 10 TFLOP, ~20 s / 0,2 TFLOP | idem |
| Encodage (affectation, fait par LanceDB) | 0,15 TFLOP | 0,7 TFLOP |
| e-means (mini-batch, ~1/10 des epochs) | ~1/10 des lignes Lloyd ci-dessus | idem |

`offer_cluster` coûte environ un tiers (N = 1,07 M). Mémoire : 1,6 GB pour 3,08 M vecteurs float32. Entraîner
l'index est donc négligeable, quel que soit l'algorithme : le choix se fait sur la reproductibilité et la
complétude, pas sur le calcul. Seule la recherche exacte retrouve les quasi-doublons perdus par l'approximation.

**Tester e-means** : construire deux fois l'index sur les mêmes vecteurs (échantillon de 50 k offres `LIVRE_PAPIER`
sans édition, run A2) avec `kmeans_algorithm="emeans"`, puis deux fois avec Lloyd, et comparer les paires
retournées. Paires identiques avec e-means : option à un paramètre, dès que lancedb l'expose en version stable.

**Taille du problème** (run A2 `linkage_20261230T112654`, filtres `edition` × `offer_subcategory_id`, `edition` nulle
= un groupe par sous-catégorie) :
- `product` : 850 k requêtes, 3,08 M produits, 5,5 milliards de comparaisons, dont 76 % dans `LIVRE_PAPIER` éditions
  1 et 2 ;
- `offer_cluster` : 1,07 M offres, 133 milliards de comparaisons, dont 67 % dans le seul groupe `LIVRE_PAPIER` sans
  édition (299 k offres) ; le groupe médian a une cible, 99 % des groupes en ont moins de 2 346.

Soit ~35 TFLOP en vecteurs de 128 dimensions : quelques minutes en produits matriciels par blocs (numpy, groupe par
groupe, paires `distance ≤ 0.1`), bien plus avec une requête LanceDB exacte par offre.

**Suite proposée.** Benchmarker la recherche exacte sur le pire groupe (`LIVRE_PAPIER` sans édition), par blocs et en
LanceDB flat. Si les blocs tiennent : retrieval exact dans `src/retrieval/`, avec la borne explicite, sans nouvelle
dépendance. Les résultats changent (plus de paires) : PR à part, vérifiée avec `item-linkage-mapping-check`
(avant / après), puis deux runs de suite pour vérifier « identique ».

---

## 5. Layout cible

```
item_linkage/
├── main.py                        # dispatcher typer : main.py <step> --workflow <name> ...
├── cli/                           # commandes fines, une par étape, appelées par le DAG
│   ├── preprocess.py
│   ├── prepare_tables.py          # étape 2 ; disparaît à l'étape 3 (section candidates des configs)
│   ├── retrieve.py                # build-index + candidates → targets
│   ├── match.py
│   ├── cluster.py                 # graphe + ids à l'étape 2
│   ├── assign_ids.py              # étape 3 : sorti de cluster.py
│   └── evaluate.py
├── configs/
│   └── workflows/                 # un YAML par workflow
│       ├── product.yaml           # étape 3
│       ├── offer_cluster.yaml     # étape 3
│       ├── ean_group.yaml         # étape 4
│       └── book_work.yaml         # étape 6 (level: work)
├── src/
│   ├── constants.py               # infra seulement : env, MLflow, tailles de batch, LanceDB, préfixes d'id
│   ├── config.py                  # WorkflowConfig (pydantic) + load_workflow_config()
│   ├── candidates/                # CE QU'ON RELIE : schéma + contrat par type (pas de BigQuery)
│   │   ├── offers.py              #   offer_id, textes, sous-catégorie, embedding, content_hash
│   │   └── items.py               #   étape 6 : item_id + métadonnées représentatives
│   ├── targets/                   # À QUOI ON LE RELIE : ensembles de référence
│   │   ├── products.py            #   produits backend (les sources d'aujourd'hui)
│   │   ├── existing_groups.py     #   clusters / EAN groups / works existants (étape 5)
│   │   └── self.py                #   les candidats eux-mêmes (offer_cluster)
│   ├── preprocessing/             # nettoyage texte, édition / oeuvre, vecteurs normalisés L2
│   │   └── features.py            #   registre d'extracteurs nommés (normalize_author, parse_isbn…)
│   ├── retrieval/                 # rappel : candidates → targets
│   │   ├── ann.py                 #   LanceDB (aujourd'hui)
│   │   └── key_blocking.py        #   clé exacte (EAN, auteur…), étapes 4 et 6
│   ├── matching/                  # précision
│   │   ├── engine.py              #   moteur commun (recordlinkage)
│   │   └── rules.py               #   features + matches_required, puis all / any / none (étape 6)
│   ├── clustering/                # composantes connexes, regroupement par clé, cannot-link (étape 6)
│   ├── identity/                  # « qui est l'item » (ou l'œuvre)
│   │   ├── ids.py                 #   ancre, resolve_reference_id (départage, réutilisation de l'id cible)
│   │   └── representative.py      #   offre représentative (étape 4 : la plus complète ; étape 6 : requis)
│   ├── evaluation/                # métriques et rapports MLflow, par workflow et par niveau
│   ├── workflows/                 # composition des étapes, sans logique propre
│   └── common/
│       ├── io.py                  # lecture parquet sur GCS (ex utils/common.py)
│       ├── gcs.py                 # écriture parquet sur GCS (ex utils/gcs_utils.py)
│       ├── mlflow.py
│       ├── contract.py            # links (entity_id, group_id, link_method, level, content_hash) + unmatched
│       └── sinks.py               # mapping_snapshot (item_offer_mapping, item_work_mapping)
├── tests/                         # même structure que src/
├── streamlits/                    # outils d'analyse, pas lancés par le DAG
└── docs/                          # arborescence : étape 3, « Documentation »
```

Côté SQL BigQuery lancé par le DAG (`orchestration/dags/dependencies/ml/linkage/sql/`) :

```
candidates_offers.sql          # requête des candidats d'aujourd'hui ; scope: all | delta (étape 5)
targets_products.sql           # requête des sources d'aujourd'hui
targets_existing_groups.sql    # étape 5 : clusters / groupes existants avec leur item_id
build_mapping.sql              # lignes recopiées + linked_<workflow> par priorité
```

Les ensembles de candidats et de cibles sont **construits en BigQuery par le DAG**, puis passés au job en parquet.
Les modules `candidates/` et `targets/` ne définissent que **le schéma et le contrat** de chaque type : colonnes, id,
calcul du delta. C'est la règle de `jobs/ml_jobs/AGENTS.md`, qui demande d'éviter l'accès direct à BigQuery depuis le
job.

Où vont les fichiers actuels :

| Aujourd'hui | Cible |
|---|---|
| `linkage_item_candidates_data.sql` | `candidates_offers.sql` + contrat dans `src/candidates/offers.py` |
| `linkage_item_sources_data.sql` | `targets_products.sql` + contrat dans `src/targets/products.py` |
| `prepare_tables.py` (`filter_candidates`) | section `candidates` des configs (`subcategories`, `from_unmatched_of`) |
| `preprocess.py` | `src/preprocessing/` + `cli/preprocess.py` |
| `build_semantic_space.py`, `linkage_candidates.py`, `model/semantic_space.py` | `src/retrieval/ann.py` + `cli/retrieve.py` |
| `link_items.py` | `src/matching/` + `cli/match.py` |
| `assign_linked_ids.py` | `src/clustering/` (graphe) + `src/identity/ids.py` (`assign_cluster_id`) + `cli/cluster.py` |
| `evaluate.py` | `src/evaluation/` + `cli/evaluate.py` |
| `utils/` | `src/common/io.py`, `src/common/gcs.py`, `src/common/mlflow.py` |
| `constants.py` | `src/constants.py` (infra) + `configs/workflows/*.yaml` (par workflow) |
| `build_mapping.sql` | inchangé à l'étape 2 ; fusion générique des `linked_<workflow>` à l'étape 3 |

Ordre d'arrivée :

| Étape | Ce qui arrive |
|---|---|
| 2 (déplacement pur) | `main.py`, `cli/`, `src/{preprocessing,retrieval,matching,clustering,identity,evaluation,common}` |
| 3 (workflows) | `configs/`, `config.py`, `workflows/`, `candidates/offers.py`, `targets/{products,self}.py`, `common/contract.py`, `common/sinks.py` |
| 4 (EAN) | `retrieval/key_blocking.py`, `ean_group.yaml`, `identity/representative.py` (offre la plus complète), ancre par `completion_score` dans `identity/ids.py` |
| 5 (incrémental) | `candidates.scope: delta` / `affected_groups`, `targets/existing_groups.py`, `resolve_reference_id`, table `cluster_edges` |
| 6 (`book_work`) | `candidates/items.py`, `matching/rules.py` (`all` / `any` / `none`), contraintes cannot-link, `item_work_mapping` |

---

## 6. Workflows et configs

Chaque workflow déclare ses candidats et ses cibles, puis compose les étapes dont il a besoin :

| | `product` | `ean_group` | `offer_cluster` |
|---|---|---|---|
| candidates | offres des sous-catégories synchro | offres avec un EAN | le reste + les offres non liées des workflows précédents |
| targets | produits backend | groupes EAN existants (ou les candidats eux-mêmes) | les candidats eux-mêmes (+ clusters existants à l'étape 5) |
| retrieve | ANN | aucune (clé exacte) | ANN |
| match | Jaro-Winkler sur oeuvre ≥ 0.90 | EAN égal | Jaro-Winkler sur oeuvre ≥ 0.95 |
| cluster | aucune | regroupement par EAN | composantes connexes |
| assign_ids | id de la cible (`product-<id>`) + départage | id dérivé de l'EAN | `item_cluster_o<plus ancien offer_id>` |

Il n'y a plus d'étape `route` : la sélection des candidats est dans la section `candidates`, et le SQL construit
l'ensemble.

Exemples de configs, avec les valeurs actuelles de `constants.py` :

```yaml
# configs/workflows/product.yaml
name: product
level: item
link_method: product_linkage
steps: [retrieve, match, assign_ids]

candidates:
  type: offers
  subcategories: [LIVRE_PAPIER, SUPPORT_PHYSIQUE_MUSIQUE_CD, SUPPORT_PHYSIQUE_MUSIQUE_VINYLE, SEANCE_CINE]
  scope: all                       # étape 5 : delta
targets:
  type: products

retrieval: {method: ann, filters: [edition, offer_subcategory_id], distance_upper_bound: 0.1}
matching:
  features: {oeuvre: {method: jarowinkler, threshold: 0.90, missing_value: 0}}
  matches_required: 1
identity:
  id_from: target
  resolve_reference: [previous_id, oldest_id]
```

```yaml
# configs/workflows/offer_cluster.yaml
name: offer_cluster
level: item
link_method: offer_clustering
steps: [retrieve, match, cluster, assign_ids]

candidates:
  type: offers
  exclude_subcategories_of: product
  from_unmatched_of: ean_group     # product avant l'étape 4
  scope: all
targets:
  type: self                       # étape 5 : [self, existing_groups]

retrieval: {method: ann, filters: [edition, offer_subcategory_id], distance_upper_bound: 0.1}
matching:
  features: {oeuvre: {method: jarowinkler, threshold: 0.95, missing_value: 0}}
  matches_required: 1
clustering: {method: connected_components, min_size: 2, existing_groups: mergeable}
identity: {id_from: anchor, id_prefix: item_cluster_o}
```

`src/config.py` valide chaque fichier au démarrage de l'étape :
- les étapes, les types de `candidates` et de `targets` sont connus ;
- la section `retrieval` est présente si et seulement si `retrieve` fait partie des étapes, et de même pour
  `cluster` ;
- les méthodes de matching sont connues.

Une config fausse échoue avant toute lecture de données.

---

## 7. Interface DAG ↔ job

| Question | Responsable |
|---|---|
| Quels workflows tournent, dans quel ordre, avec quelles étapes | DAG : `LINKAGE_WORKFLOWS` |
| Priorité de chaque workflow dans le mapping final | DAG → `build_mapping.sql` |
| Mode (`incremental` / `full`) et construction des `candidates` / `targets` | DAG + SQL BigQuery |
| Fonctionnement de chaque étape pour un workflow | job : `configs/workflows/<name>.yaml` |
| Données passées entre les étapes | GCS : `gs://<ml temp bucket>/linkage_item_<env>/linkage_<ts>/<workflow>/<step>/` |

```python
# orchestration/dags/jobs/ml/link_items.py
# Doit correspondre à jobs/ml_jobs/item_linkage/configs/workflows/<name>.yaml (name, steps).
LINKAGE_WORKFLOWS = [
    LinkageWorkflow(name="product",       priority=1, steps=["retrieve", "match", "assign_ids"]),
    LinkageWorkflow(name="ean_group",     priority=2, steps=["match", "cluster", "assign_ids"]),
    LinkageWorkflow(name="offer_cluster", priority=3, steps=["retrieve", "match", "cluster", "assign_ids"]),
]

def _step_command(step: str, workflow: str, input_path: str, output_path: str) -> str:
    return (f"uv run python main.py {step} --workflow {workflow} "
            f"--input-path {input_path} --output-path {output_path}")
```

Le DAG garde **une tâche VM par étape**, donc les retries et les logs restent par étape. Le task group de chaque
workflow se termine par un chargement dans `sandbox.linked_<workflow>`.

`name` et `steps` sont écrits des deux côtés, parce que le DAG en a besoin quand Airflow le parse. Trois garde-fous
gardent les deux copies alignées :
- la CLI échoue tout de suite sur un workflow ou une combinaison d'étapes inconnus ;
- un test du job vérifie les `steps` de chaque YAML ;
- la liste du DAG est un littéral, facile à vérifier en review.

---

## 8. Contrat de sortie et mapping final

Chaque workflow écrit :
- `links` : `offer_id` (STRING), `item_id` (STRING), `link_method` (STRING), plus `content_hash` à partir de
  l'étape 5 ;
- `unmatched` : les offres que ce workflow n'a pas liées.

Ce contrat apporte deux choses :
- **Enchaînement :** les candidats d'un workflow incluent les `unmatched` du workflow précédent
  (`candidates.from_unmatched_of`, product → EAN → clusters).
- **Fusion générique :** `build_mapping.sql` fusionne les lignes recopiées et les tables `linked_<workflow>`. Il garde
  une ligne par offre, avec la priorité la plus basse puis le
  [départage](#10-identity--ids-et-offre-représentative).

---

## 9. Pipeline incrémental

### Idée

Le retrieval compare déjà des **candidats** à des **cibles** (aujourd'hui, les sources). Le mode incrémental change
seulement ce qu'on met dans chaque ensemble : les candidats se limitent au **delta** (offres nouvelles ou modifiées),
et les cibles incluent les groupes qui existent déjà.

| Workflow | `candidates` | `targets` | Id d'une offre liée |
|---|---|---|---|
| `product` | `scope: delta` | `products` (comme aujourd'hui) | `product-<id>` |
| `ean_group` | `scope: delta` | `existing_groups` (EAN groups) | id dérivé de l'EAN |
| `offer_cluster` | `scope: delta` | `[self, existing_groups]` (membres des clusters existants) | l'id du cluster existant |

Ça lève la raison pour laquelle `offer_clustering` ne peut pas être conservé aujourd'hui : avec les clusters
existants dans les cibles, les nouvelles copies d'une œuvre peuvent les rejoindre. L'ancre de cluster
(`assign_cluster_id`, plus petit `offer_id` numérique) garde déjà les ids stables. Les membres existants ont des ids
plus petits que les nouvelles offres, donc un cluster garde son id quand des offres le rejoignent, et quand deux
clusters fusionnent, l'ancre la plus ancienne gagne.

### Exemple : `offer_cluster`

Pour ce workflow, la cible est l'ensemble des candidats lui-même. Le mode incrémental ne fait qu'ajouter les clusters
existants aux cibles.

**Mode `full` (aujourd'hui) :** tous les candidats sont comparés entre eux, et tous les clusters sont reconstruits.

```yaml
candidates: {type: offers, exclude_subcategories_of: product, from_unmatched_of: ean_group, scope: all}
targets:    {type: self}
clustering: {method: connected_components, min_size: 2}
```

**Mode `incremental` :** le delta est comparé à lui-même et aux membres des clusters existants.

```yaml
candidates: {type: offers, exclude_subcategories_of: product, from_unmatched_of: ean_group, scope: delta}
targets:    {type: [self, existing_groups]}     # self = le delta ; existing_groups = membres des clusters existants
clustering: {method: connected_components, min_size: 2, existing_groups: mergeable}
identity:   {id_from: anchor, id_prefix: item_cluster_o}
```

| Lien trouvé | Résultat |
|---|---|
| nouvelle offre ↔ nouvelle offre | nouveau cluster, ancré sur son offre la plus ancienne |
| nouvelle offre ↔ membre du cluster C | l'offre rejoint C. C garde son id, car ses membres sont plus anciens que la nouvelle offre |
| nouvelle offre qui relie les clusters C1 et C2 | C1 et C2 fusionnent, l'ancre la plus ancienne gagne (`mergeable`) ; avec `frozen`, l'offre ne rejoindrait qu'un des deux |
| cluster existant sans nouveau voisin | pas recalculé : ses lignes sont recopiées par `build_mapping.sql` |

Si les membres existants ne sont jamais comparés à nouveau, le mode incrémental peut agrandir et fusionner des
clusters, mais pas les séparer. Les deux mécanismes ci-dessous gèrent la plupart des séparations sans run `full`.

### Séparer et éviter les mauvaises fusions en incrémental

Une nouvelle offre ne fait qu'ajouter des liens : elle ne rend jamais une séparation nécessaire. Une séparation est
nécessaire quand **des liens disparaissent** ou quand **un lien est faux** :

| Cause | Exemple | Géré en incrémental ? |
|---|---|---|
| un membre qui reliait deux moitiés est **modifié** | une offre renommée ne relie plus A et B | ✅ avec les arêtes stockées |
| un membre qui reliait deux moitiés est **supprimé** | même cas, l'offre disparaît | ✅ avec les arêtes stockées |
| une **nouvelle offre crée un faux pont** entre deux clusters | un titre générique relie deux œuvres différentes | ✅ prévenu plutôt que corrigé : `frozen`, ou `merge_requires` |
| la **logique ou les seuils de matching changent** | Jaro-Winkler passe de 0.95 à 0.97 | ❌ run `full` |

**1. Garder les arêtes, pas seulement les clusters.** Une table `cluster_edges` (`offer_a`, `offer_b`, `score`,
`linked_at`) stocke les paires liées à chaque run. Quand une offre est modifiée ou supprimée :
- on retire ses arêtes ;
- on recalcule les composantes connexes **du seul cluster concerné**, à partir des arêtes restantes.

Pas besoin d'ANN ni de Jaro-Winkler : c'est un petit graphe. Si le cluster se coupe, la partie qui contient l'ancre
garde l'id (`assign_cluster_id` fonctionne déjà comme ça), et l'autre partie reçoit un nouvel id.

**2. Ne reclusteriser que les clusters touchés.** Un cluster est touché s'il a gagné, perdu ou vu modifier un membre.
Ses membres reviennent dans les candidats, avec le delta :

```yaml
candidates:
  type: offers
  scope: [delta, affected_groups]      # offres nouvelles / modifiées + membres des clusters qu'elles touchent
targets:
  type: [self, existing_groups]
clustering:
  method: connected_components
  existing_groups: mergeable
  merge_requires: {min_edges: 2}       # une fusion demande au moins 2 liens, pas un seul pont
```

Le coût reste proche d'un run sur le delta seul, parce que la plupart des clusters ne sont pas touchés d'une semaine à
l'autre.

**Résultat :** le run `full` n'est plus nécessaire qu'après un changement de logique de matching ou de clustering, plus
un run de contrôle peu fréquent (par exemple trimestriel) pour rattraper la dérive. En contrepartie, il faut une table
de plus (`cluster_edges`), que `build_mapping.sql` écrit à chaque run en même temps que le mapping.

### Delta

| Offre | Détection | Action |
|---|---|---|
| nouvelle | absente de `item_offer_mapping` | candidats |
| modifiée | `content_hash` différent de celui stocké au moment du lien | retirée de son item, candidats |
| supprimée | absente de `global_offer` | ligne supprimée |
| inchangée | tout le reste | ligne recopiée |

`all_items_offer_names_128` a déjà un `content_hash`. Le mapping gagne une colonne `content_hash`, stockée au moment
du lien.

### Où ça se place

- **BigQuery (DAG) :** `candidates_offers.sql` (avec `scope: delta` ou `[delta, affected_groups]`) et
  `targets_existing_groups.sql` construisent les ensembles. `build_mapping.sql` recopie les lignes, supprime les offres
  disparues, et écrit `cluster_edges`. Le job reçoit deux ensembles
  parquet et ne sait pas dans quel mode il tourne.
- **Job :** `targets/existing_groups.py` définit le contrat des groupes existants, et `identity/ids.py` réutilise
  l'`item_id` de la cible quand une offre y est liée (`resolve_reference_id`). La config dit si les groupes existants
  peuvent fusionner (`existing_groups: mergeable`, l'ancre la plus ancienne gagne) ou restent figés
  (`existing_groups: frozen`, rattachement à un seul groupe, comme le vote majoritaire d'`event_linkage`).
- **Param du DAG** `link_mode: incremental | full`, qui remplace `preserved_link_methods` (une forme partielle de
  mode incrémental) :
  - `incremental` (hebdomadaire, par défaut) : `candidates.scope: delta` ;
  - `full` (après un changement de logique, plus un run de contrôle peu fréquent, ou lancé à la main) : tous les
    candidats, comme aujourd'hui.

### Limites

- **Séparations :** gérées en incrémental quand elles viennent d'une offre modifiée ou supprimée (arêtes stockées,
  clusters touchés reclusterisés). Une séparation due à un changement de logique ou de seuil demande toujours un run
  `full`.
- **Faux ponts déjà fusionnés :** `merge_requires` réduit le risque, mais une fusion faite à tort avant son ajout n'est
  corrigée que par un run `full`.
- **Ancre modifiée :** si l'offre qui sert d'ancre à un cluster change, le cluster peut changer d'id. Les runs `full`
  gèrent aussi ce cas.
- **Taille de l'index :** les cibles des clusters contiennent toutes les offres en cluster. Mesurer la
  taille et le coût de l'index ANN.

---

## 10. Identity : ids et offre représentative

`identity/` répond à « qui est l'item » : son `item_id`, et plus tard son offre représentative.

**Id de cluster :** `item_cluster_o<ancre>`, où l'ancre est le plus petit `offer_id` numérique du cluster. Les ids
sont comparés en entiers, donc `offer-9` < `offer-10`. Stable entre les runs. La PR #6127 a déplacé la clé de tri
dans `utils/common.py` (`numeric_id_sort_key`), partagée par l'ancre des clusters et par le départage produit.

**Ancre par complétude (à partir de l'étape 4).** L'ancre devient l'offre du cluster qui a le meilleur
`completion_score` (dbt `ml_metadata__offer_quality`), quand ses offres en ont un. Le format ne change pas
(`item_cluster_o<offer_id>`) : seul le choix de l'offre change. L'ancre est choisie, dans l'ordre :
1. **l'ancre précédente** : si une offre du cluster avait pour `item_id` précédent un `item_cluster_o<x>` et que l'offre
   `x` est encore dans le cluster, l'id est gardé. S'il y en a plusieurs (deux clusters qui fusionnent), la mieux notée
   gagne, puis la plus petite ;
2. sinon **le meilleur `completion_score`** ; les offres sans score passent après celles qui en ont un ;
3. à score égal, le plus petit `offer_id` numérique (la règle actuelle).

- **Pourquoi la règle 1 :** sans elle, l'id d'un cluster changerait dès qu'une offre plus complète le rejoint ou
  qu'un score bouge (une image ajoutée), alors que l'ancre actuelle ne change que si son offre quitte le cluster. Les
  `item_id` alimentent la recommandation et les embeddings : ce churn les casserait. Avec la règle 1, les clusters
  existants gardent leur id au passage à la nouvelle règle ; seuls les nouveaux clusters, et ceux qui perdent leur
  ancre, sont ancrés sur l'offre la plus complète.
- **Données :** la requête des candidats exporte `completion_score` (null si absent) avec `previous_item_id`. Le job
  ne lit pas BigQuery.
- **Offre représentative :** à la création du cluster, l'ancre est l'offre la plus complète, donc aussi la meilleure
  offre représentative. Ensuite l'ancre reste (stabilité), alors que l'offre représentative peut changer : les deux
  rôles restent séparés dans `identity/ids.py` (ancre) et `identity/representative.py`.
- **Résultats :** la règle change des ids, donc pas avant l'étape 4. Vérification avec `item-linkage-mapping-check`
  (attendu « stable » sur les clusters existants). L'invariant « `item_cluster_o<plus petit offer_id>` » du skill
  `item-linkage-plan` devient « `item_cluster_o<offer_id de l'ancre>` ».

**Départage des ex-aequo produit.** Cas : un candidat lié à plusieurs produits avec le même meilleur
`oeuvre_score`. `postprocess_matching` garde tous ces couples (`num_duplicate_matches`).
- Avant (sur `master`), ni `link_items.py` ni `build_mapping.sql` ne choisissait. dbt choisissait dans
  `int_applicative__offer_item_id` : le `left join item_offer_mapping` dupliquait l'offre avec le même
  `offer_updated_date`, donc le `qualify row_number()` ne pouvait pas départager, et le résultat n'était pas garanti.
- La PR #6127 départage dans le job, dans `link_items.py` (`resolve_product_ties`). `linked_product` a une ligne
  par candidat, et la colonne `has_product_tie`. Le produit gardé est, dans l'ordre :
  1. l'`item_id` précédent de l'offre (`previous_item_id`, envoyé par la requête des candidats), s'il fait partie des
     ex-aequo ;
  2. sinon le produit le plus ancien, c'est-à-dire le plus petit `product_id` numérique (`product-99` avant
     `product-100`) ;
  3. puis l'ordre des chaînes pour les ids inattendus, comme repli déterministe.
- `recompute_product_ties=true` recalcule les seuls liens conservés marqués `has_product_tie`, et passe
  `--recompute-product-ties` au job pour ignorer l'`item_id` précédent. On l'utilise après un changement de la règle,
  au lieu de tout recalculer.
- L'étape « produit le plus ancien » n'a de sens que si le `product_id` est un auto-incrément du backend et n'est pas
  dérivé d'un id externe comme l'EAN. **À confirmer.**
- Aux étapes 2–3, cette règle part dans `identity/ids.py` (`resolve_reference_id`).

**Offre représentative** (plus tard, `identity/representative.py`) :
- Une seule règle pour tout le pipeline, à la place des deux actuelles (voir la [section 1](#1-pourquoi)).
- Les bookings changent tous les jours, alors que le linkage tourne une fois par semaine. Les règles basées sur les
  offres elles-mêmes (titre majoritaire, champs fusionnés) ont leur place dans le job. Les règles basées sur les
  bookings restent mieux dans dbt.

---

## 11. Extensions : catégories et niveaux (work)

### Par catégorie : de la config seulement

Une catégorie est un workflow dont les `candidates` choisissent les sous-catégories, avec ses propres features et seuils :

```yaml
# configs/workflows/book_product.yaml
name: book_product
level: item
candidates: {type: offers, subcategories: [LIVRE_PAPIER]}
targets: {type: products}
matching:
  features:
    oeuvre:    {method: jarowinkler, threshold: 0.92}
    performer: {method: jarowinkler, threshold: 0.85}
  matches_required: 2
```

Il faut seulement un **registre de features dans `preprocessing/`** : des extracteurs nommés (`normalize_author`,
`parse_isbn`…), choisis par la config et validés par `src/config.py`. Une feature propre à une catégorie est alors une
fonction et une ligne de YAML, sans `if category == ...` dans le code.

### Un concept parapluie : des niveaux

Le modèle actuel n'a qu'un niveau : **offre → item**. Une œuvre de livre se place **au-dessus** de l'item :

```
offre ──▶ item (édition : product-* / EAN group / cluster) ──▶ work (book-work-*)
          niveau 1 : item_offer_mapping                        niveau 2 : item_work_mapping
```

**Ne pas fusionner les éditions dans l'`item_id`.** La recommandation, les embeddings et les analytics considèrent
qu'un `item_id` est une édition. Y fusionner des éditions changerait son sens sans prévenir, pour tous les
consommateurs en aval. Une œuvre est un nouvel id, dans sa propre table, que les consommateurs choisissent d'utiliser.

Ce qui change dans la structure :

| Partie | Changement |
|---|---|
| Config de workflow | clés `level: item \| work` et `candidates.type: offers \| items` (présentes dès l'étape 3) |
| Étapes (`retrieve`, `match`, `cluster`, `assign_ids`) | **réutilisées telles quelles**, appliquées à des items au lieu d'offres |
| Contrat de sortie | généralisé en `entity_id → group_id`, avec `level` et `link_method` |
| `identity/representative.py` | **requis** : une œuvre se construit à partir des métadonnées de chaque item (titre, auteur) |
| `identity/ids.py` | ancre de work, par exemple `book-work-<plus ancien item>`, avec la même règle de stabilité que les clusters |
| DAG | `LINKAGE_WORKFLOWS` groupés par niveau ; le niveau 2 tourne après tous les workflows de niveau 1 |
| Mapping | un `build_mapping` par niveau : `item_offer_mapping`, `item_work_mapping` |
| Mode incrémental | même mécanisme : `candidates.scope: delta` (items nouveaux ou modifiés), `targets` = works existantes |

Exemple de config de niveau `work` :

```yaml
# configs/workflows/book_work.yaml
name: book_work
level: work
link_method: book_work
steps: [retrieve, match, cluster, assign_ids]

candidates:
  type: items                      # sortie des workflows de niveau 1 (product, ean_group, cluster)
  subcategories: [LIVRE_PAPIER]
targets:
  type: self                       # étape 5 : [self, existing_groups] (works existantes)

retrieval:
  method: key_blocking             # les candidats partagent un auteur normalisé : pas besoin d'ANN
  key: author_normalized

matching:
  rules:
    all:
      - author: {method: exact}
      - title:  {method: jarowinkler, threshold: 0.92}
    none:
      - language_conflict: {method: different}   # cannot-link : deux langues = deux œuvres

clustering:
  method: connected_components
  constraints: cannot_link         # empêche A~B~C de fusionner deux œuvres différentes

identity:
  id_from: anchor
  id_prefix: book-work-
```

Les noms (`book_work`, `book-work-`, les seuils) sont des exemples, à fixer à la conception.

### À ajouter au layout pour l'étape 6

1. **Des règles de matching plus riches :** `all` / `any` / `none` à la place de `features` + `matches_required`, pour
   écrire « même auteur **et** titre proche, mais pas une autre langue ».
2. **D'autres méthodes de retrieval :** `ann` (aujourd'hui) et `key_blocking` (regroupement par une clé comme
   l'auteur ou la racine ISBN), moins coûteux et mieux adapté aux œuvres.
3. **Des contraintes dans le clustering :** au niveau `work`, les composantes connexes peuvent enchaîner trop loin
   (A ~ B ~ C fusionne A et C). Il faut des contraintes cannot-link, ou une méthode plus stricte que les composantes
   connexes.
4. **Une évaluation par niveau :** les œuvres ont besoin de leurs propres labels et métriques dans `evaluation/`.

### Effort

| Extension | Effort |
|---|---|
| Une nouvelle catégorie dans le modèle à un niveau | **faible** : un YAML et, si besoin, un extracteur de features |
| Une nouvelle heuristique dans un niveau existant (ex. EAN) | **faible** : un YAML et une méthode de matching ou de clustering |
| Un nouveau niveau (works) | **moyen** : `level` / `candidates.type: items`, contrat généralisé, deuxième mapping, `representative.py`, ordre dans le DAG |
| La qualité d'un nouveau niveau (éviter les sur-fusions) | **le vrai travail** : règles de matching, contraintes cannot-link, labels |

---

## 12. Questions ouvertes

| Question | Réponse proposée | À valider avec |
|---|---|---|
| Règle de départage produit | implémentée dans #6127 : `item_id` précédent, puis plus petit `product_id` numérique. Reste à confirmer que le `product_id` est un auto-incrément | l'équipe backend |
| Sens de `linked_at` | implémenté dans #6127 : date du premier lien à cet item, gardée quand l'`item_id` ne change pas ; sinon la date du run | l'équipe (validation) |
| Fréquence des runs `[]` avant l'étape 5 | à la main, après un changement du matching produit, plus un run mensuel | l'équipe |
| Ordre des workflows | product → EAN → offer cluster | l'équipe, à la conception de l'EAN |
| Format d'id et priorité des EAN groups | id dérivé de l'EAN ; priorité entre product et cluster | conception de l'EAN |
| Fréquence des runs `full` | après un changement de logique, plus un run de contrôle trimestriel | l'équipe, après avoir mesuré la dérive des runs incrémentaux |
| Seuil de fusion des clusters existants | `merge_requires: {min_edges: 2}` | l'équipe, à mesurer sur les labels |
| Règle d'offre représentative | aligner sur dbt `ml_input__item_metadata` | DA / consommateurs en aval |
| Objectifs du trimestre | ceux de la [section 3](#3-objectifs-du-trimestre-et-choix-du-layout), à confirmer | l'équipe / le PO |
| Règles d'une œuvre de livre | même auteur normalisé + titre proche, langue différente = cannot-link | l'équipe, avec des labels |
| Consommateurs du `work_id` | aucun au départ ; à ouvrir après évaluation | recommandation, analytics |

---

## 13. Risques

| Risque | Mitigation |
|---|---|
| Le DAG et le job divergent (noms, étapes) | CLI qui échoue tout de suite, test du job sur les configs, liste littérale dans le DAG |
| Le refactoring change les résultats par erreur | les étapes 2–3 sont des déplacements purs, vérifiés en comparant `item_offer_mapping` après un run complet en dev |
| Un déploiement pendant un run | livrer le DAG et le job dans la même PR ; ne pas merger pendant un run ; `max_active_runs=1` |
| Dérive du mode incrémental (séparations ratées, liens périmés) | `cluster_edges` + reclustering des clusters touchés ; `content_hash` ; run `full` de contrôle |
| `cluster_edges` désynchronisée du mapping | écrite par le même `build_mapping.sql`, dans le même run ; test de cohérence (chaque cluster = composantes de ses arêtes) |
| L'index ANN grossit avec les cibles | mesurer en stg avant d'activer `incremental` en prod |
| Sur-fusion au niveau `work` (des œuvres différentes réunies par enchaînement) | contraintes cannot-link, labels d'évaluation, pas de consommateur avant validation |
| Le `work_id` est utilisé à la place de l'`item_id` | table séparée `item_work_mapping`, `item_id` inchangé, sens du `work_id` documenté |
