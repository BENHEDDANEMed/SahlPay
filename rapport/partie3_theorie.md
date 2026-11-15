# Partie 3 — Spark SQL et DataFrames

Notebook : `notebooks/partie3_dataframes.ipynb`. Mêmes données qu'en Partie 2 (couche Bronze).

## 1. Lecture avec un schéma explicite

Les deux fichiers sont lus avec un `StructType` écrit à la main (10 colonnes pour les transactions, 6 pour les commerçants), sans inférence. Avantages :
- **Performance :** Spark ne lit pas le fichier une première fois pour deviner les types.
- **Fiabilité :** `amount_mad` est un `double`, `event_time` un vrai `timestamp`. Un contrôle confirme qu'aucune date n'est mal lue (0 valeur nulle).
- **Réutilisation :** le même schéma servira en Partie 4 pour décoder les messages Kafka avec `from_json`.

## 2. Même calcul en DataFrame et en SQL

`filter(status = 'COMPLETED')` → `dropDuplicates(["tx_id"])` → `groupBy("city").agg(sum, count, avg)`. En SQL, la déduplication est faite par un `GROUP BY tx_id` dans une CTE (`WITH completed AS ...`).

Les trois versions (RDD, DataFrame, SQL) donnent **exactement les mêmes résultats** : 15 148 transactions, Casablanca 1 200 839,31 MAD (4 267 transactions, moyenne 281,42). Le code DataFrame est bien plus court et lisible que la version RDD : on décrit **ce qu'on veut**, pas **comment le calculer**.

## 3. Jointure avec le référentiel : montant par catégorie et par ville

Les paiements P2M (11 067) sont joints aux commerçants avec `payee_id = merchant_id`.

| Catégorie | Montant encaissé (MAD) | Nb paiements | Panier moyen (MAD) |
|---|---:|---:|---:|
| e-commerce | 1 005 959,75 | 1 402 | 717,5 |
| carburant | 494 758,06 | 1 527 | 324,0 |
| épicerie | 394 234,37 | 3 365 | 117,2 |
| restauration | 351 815,33 | 2 439 | 144,2 |
| pharmacie | 168 177,93 | 894 | 188,1 |
| télécom | 89 145,67 | 1 440 | 61,9 |

Le top par ville et catégorie est **Casablanca / e-commerce** (319 919,82 MAD), puis Rabat / e-commerce (237 496,00) et Casablanca / carburant (189 068,38).

**Lecture :** l'épicerie fait le plus de paiements (3 365) mais avec de petits paniers. L'e-commerce fait 2,4 fois moins de paiements mais rapporte 2,5 fois plus (panier moyen de 717 MAD).

## 4. UDF Python ou `when/otherwise`

Tranches calculées sur les 49 054 événements dédoublonnés : **standard 41 755, micro 6 262, élevé 1 037**.

| Version | Temps |
|---|---:|
| UDF Python `amount_band` | 2,11 s |
| `when / otherwise` (expression native) | 0,96 s |

La version native est **2,2 fois plus rapide**. Les plans physiques montrent pourquoi :
- **Avec UDF**, le plan contient un nœud `BatchEvalPython [amount_band(amount_mad)]`. Pour chaque lot de lignes, Spark doit sérialiser les données de la JVM, les envoyer à un processus Python séparé, exécuter la fonction ligne par ligne, puis renvoyer le résultat à la JVM. Pour Catalyst, l'UDF est une **boîte noire** : il ne peut ni l'optimiser ni la combiner avec le reste du plan.
- **Avec `when/otherwise`**, la tranche devient une simple expression `CASE WHEN (amount_mad < 50.0) THEN micro WHEN (amount_mad <= 2000.0) THEN standard ELSE eleve END` dans le nœud `Project`. Tout reste dans la JVM, et Tungsten génère du code Java compilé pour l'ensemble de l'étape (*whole-stage code generation*). Il n'y a aucun échange avec Python.

Règle : n'utiliser une UDF Python que si aucune fonction native de `pyspark.sql.functions` ne permet le calcul.

## 5. Couche Silver en Parquet partitionné

Les événements nettoyés (doublons `(tx_id, status)` supprimés, colonnes `amount_band` et `event_date` ajoutées) sont écrits dans `s3a://lake/silver/transactions_history/`, **partitionnés par `city`** : 49 054 lignes, un dossier `city=...` par ville (Casablanca 13 818, Rabat 6 638, … Tétouan 1 875).

Intérêts du Parquet partitionné :
- **Format colonnaire et compressé :** une requête lit seulement les colonnes utiles.
- **Schéma stocké dans le fichier.**
- **Élagage de partitions :** un filtre `city = 'Rabat'` ne lit que le dossier `city=Rabat`.

Cette couche Silver sert de base à l'analyse de graphes de la Partie 6.

## 6. Lecture du plan `explain(True)` de la jointure

**Plan logique (Parsed / Analyzed).** C'est la traduction directe du code : `Relation json` → `Filter(status = COMPLETED)` → `Deduplicate [tx_id]` → `Filter(type = P2M)` → `Join Inner (payee_id = merchant_id)` avec `Project [merchant_id, name, category]`. L'étape *Analyzed* ajoute les types de chaque colonne.

**Plan optimisé par Catalyst (Optimized).** On voit plusieurs règles d'optimisation appliquées automatiquement :
- `Deduplicate` est remplacé par un `Aggregate` avec des fonctions `first()` : c'est ainsi que Spark réalise concrètement la déduplication.
- **Ajout de filtres déduits :** `isnotnull(status)`, `isnotnull(payee_id)`, `isnotnull(merchant_id)`. Une valeur nulle ne peut pas satisfaire la condition de jointure, donc on l'écarte le plus tôt possible.
- **Élagage de colonnes :** côté commerçants, seules `merchant_id`, `name` et `category` sont lues. `ReadSchema` ne contient ni `city`, ni `latitude`, ni `longitude`.

**Plan physique.**
- **Filtres poussés à la lecture :** `PushedFilters: [IsNotNull(status), EqualTo(status,COMPLETED)]`. Le filtre est appliqué dès la lecture du fichier.
- **Stratégie de jointure : `BroadcastHashJoin` (BuildRight).** La table des commerçants (300 lignes) est bien plus petite que le seuil `spark.sql.autoBroadcastJoinThreshold` (10 Mo). Spark l'envoie donc entière à chaque executor (`BroadcastExchange`), et chacun fait la jointure localement avec une table de hachage. **Le côté transactions n'a pas besoin d'être redistribué pour la jointure.**
- Le seul `Exchange hashpartitioning(tx_id, 200)` vient de la déduplication. Le nombre 200 est la valeur par défaut de `spark.sql.shuffle.partitions`. `AdaptiveSparkPlan isFinalPlan=false` indique que l'exécution adaptative (AQE) peut encore ajuster ce plan pendant l'exécution, par exemple en regroupant les petites partitions.

**Confirmation dans Spark UI (onglet SQL / DataFrame).** Le schéma d'exécution de la jointure montre le bloc `BroadcastExchange` : 300 lignes (les commerçants), 2,0 Mio envoyés à chaque executor, collectés en 644 ms. Ce bloc alimente directement le `BroadcastHashJoin`, qui produit **11 067 lignes**, c'est-à-dire exactement le nombre de paiements P2M validés.

**DAG d'un stage (onglet Jobs).** Le premier stage de l'agrégation enchaîne `Scan json` → `WholeStageCodegen (1)` → `SortAggregate` → `Exchange`. Le bloc `WholeStageCodegen` montre que Tungsten a fusionné plusieurs opérateurs en une seule fonction Java compilée. L'`Exchange` final marque la frontière du shuffle vers le stage suivant.

**Comparaison : `SortMergeJoin` forcé.** En désactivant le broadcast (`autoBroadcastJoinThreshold = -1`), le plan devient un `SortMergeJoin` :
- **deux** `Exchange hashpartitioning(..., 200)` supplémentaires, un par table, sur la clé de jointure ;
- un `Sort` de chaque côté ;
- puis la fusion des deux flux triés.

Les deux tables passent donc par un shuffle complet. Pour une petite table de référence, le broadcast est bien plus efficace. Le `SortMergeJoin` reste nécessaire quand les deux tables sont grandes.

## 7. RDD, DataFrame et Dataset

| Critère | RDD | DataFrame | Dataset |
|---|---|---|---|
| Structure | Objets quelconques (ici des dict Python) | Colonnes nommées et typées (schéma) | Objets typés + schéma |
| Typage vérifié | À l'exécution | À l'exécution (erreur de colonne détectée à l'analyse) | À la **compilation** (Scala/Java) |
| Optimisation Catalyst | Non : Spark exécute exactement les lambdas écrites | Oui : réécriture du plan, filtres poussés, élagage de colonnes, choix de jointure | Oui |
| Tungsten (mémoire binaire, code généré) | Non | Oui | Oui |
| Coût en PySpark | Chaque ligne passe par Python (sérialisation) | Le calcul reste dans la JVM | **N'existe pas en Python** (Scala/Java uniquement) |

**Temps mesurés (même calcul : total par ville, lecture comprise) :**

| API | Temps |
|---|---:|
| RDD (Partie 2) | 2,20 s |
| DataFrame (cellule 6) | 2,07 s |

**Analyse :** avec l'API RDD en PySpark, chaque ligne est décodée par `json.loads` et traitée par des lambdas dans des processus Python. Avec les DataFrames, la lecture JSON, le filtre et l'agrégation sont faits par la JVM, sur un plan optimisé par Catalyst et compilé par Tungsten. Sur seulement 50 000 lignes, l'écart reste faible, car le coût fixe de Spark (planification, lancement des tasks, shuffle) domine. Les premiers lancements sont aussi plus lents : la cellule 4 a pris 6,54 s, à cause du démarrage de la JVM, de la génération de code et de la lecture du fichier dans MinIO. Sur des millions de lignes, l'avantage des DataFrames devient net.

**Conclusion :**
- **DataFrame** : le choix par défaut en PySpark, plus court, plus lisible et optimisé.
- **RDD** : réservé aux traitements que l'API structurée ne sait pas exprimer.
- **Dataset** : apporte en plus la sécurité de typage à la compilation, mais seulement en Scala ou en Java.
