# Partie 2 — Traitement batch avec SparkCore (RDD)

Données : `transactions_history.jsonl` (50 000 événements, générés avec `producer.py --mode file --n 50000 --seed 42`), copié dans `s3a://lake/bronze/history/`.
Notebook : `notebooks/partie2_rdd.ipynb`.

## 1. Démarche

1. `sc.textFile()` charge le fichier : un élément du RDD = une ligne de texte. `map(json.loads)` transforme chaque ligne en dictionnaire.
2. `filter` garde les événements `COMPLETED` (15 437). Comme le générateur envoie ~2 % de doublons (même `tx_id`, même `status`), on garde un seul événement par `tx_id` avec `reduceByKey(lambda a, b: a)` : il reste **15 148 transactions validées**. Sans cette étape, 289 paiements seraient comptés deux fois.
3. Le RDD `completed_uniques` est mis en cache (`cache()`) car il est réutilisé par trois calculs.
4. Total par ville : `map` vers `(ville, montant)` puis `reduceByKey(+)`.
5. Moyenne par ville en un seul passage : `aggregateByKey((0.0, 0), seqOp, combOp)` calcule la somme et le nombre ensemble ; `seqOp` ajoute un montant à l'accumulateur dans une partition, `combOp` fusionne les accumulateurs de deux partitions.
6. Top 5 : comptage des paiements P2M par commerçant (`reduceByKey`), jointure avec `merchants.json` pour les noms, puis `takeOrdered(5)`.

## 2. Résultats

| Ville | Total encaissé (MAD) | Nb transactions | Montant moyen (MAD) |
|---|---:|---:|---:|
| Casablanca | 1 200 839,31 | 4 267 | 281,42 |
| Tanger | 629 161,15 | 1 611 | 390,54 |
| Rabat | 553 586,30 | 2 042 | 271,10 |
| Agadir | 486 963,19 | 1 244 | 391,45 |
| Fès | 430 654,55 | 1 592 | 270,51 |
| Tétouan | 341 948,60 | 574 | 595,73 |
| Marrakech | 331 104,33 | 1 495 | 221,47 |
| Oujda | 262 985,21 | 766 | 343,32 |
| Meknès | 241 963,81 | 885 | 273,41 |
| Kénitra | 176 276,32 | 672 | 262,32 |

Top 5 des commerçants par nombre de paiements validés :

| Rang | Commerçant | Ville | Catégorie | Paiements |
|---|---|---|---|---:|
| 1 | M-032 Phone Shop Medina 32 | Oujda | télécom | 67 |
| 2 | M-193 Phone Shop Oasis 193 | Oujda | télécom | 65 |
| 3 | M-274 Parapharmacie Al Baraka 274 | Rabat | pharmacie | 62 |
| 4 | M-091 Grill Al Fath 91 | Tanger | restauration | 61 |
| 5 | M-237 Boutique Web Annour 237 | Rabat | e-commerce | 61 |

**Lecture :** Casablanca concentre le plus gros volume (28 % des transactions). Tétouan a un montant moyen anormalement élevé (596 MAD, plus du double de Casablanca) avec peu de transactions : cela vient d'un anneau de transferts circulaires de gros montants injecté par le générateur dans cette ville. C'est un premier signal que la Partie 6 (graphes) doit confirmer. Les commerçants les plus actifs sont des boutiques télécom : beaucoup de petites recharges.

## 3. Transformations et actions

| Opération | Type | Rôle |
|---|---|---|
| `textFile`, `map`, `filter`, `reduceByKey`, `values`, `aggregateByKey`, `mapValues`, `join` | Transformation (lazy) | Décrit un nouveau RDD ; rien n'est calculé |
| `cache` | Transformation (marquage) | Demande de garder le RDD en mémoire au 1er calcul |
| `sortBy` | Transformation | Lazy, mais lance un petit job d'échantillonnage pour découper les clés en plages |
| `count`, `first`, `collect`, `takeOrdered` | Action | Déclenche l'exécution du DAG et renvoie un résultat au Driver |

Une transformation construit seulement le plan (le lineage). Le calcul ne démarre qu'à l'action. Chaque action crée un **job** dans Spark UI : l'application compte au total 21 stages exécutés et 11 stages ignorés (*skipped*).

## 4. DAG, stages et shuffle

Le lineage de `total_par_ville` (`toDebugString`) contient deux lignes `+-`. Chacune marque un **shuffle**, donc une frontière de stage :

```
(2) PythonRDD[47]                         <- stage 3 : somme finale par ville
 |  ShuffledRDD[13] partitionBy            <- shuffle n°2 (reduceByKey par ville)
 +-(2) PairwiseRDD[12] reduceByKey         <- stage 2 : déduplication + (ville, montant)
    |  PythonRDD[8]  CachedPartitions: 2; MemorySize: 796.9 KiB
    |  ShuffledRDD[6] partitionBy          <- shuffle n°1 (reduceByKey par tx_id)
    +-(2) PairwiseRDD[5] reduceByKey       <- stage 1 : lecture + parsing + filtre COMPLETED
       |  s3a://lake/bronze/history/transactions_history.jsonl  HadoopRDD[0]
```

Le calcul du total par ville se fait donc en **3 stages** (2 shuffles). Avec `sortBy`, un 4e stage s'ajoute. On le voit dans le DAG du job 6 : stages 11 et 12 en *skipped*, stages 13 et 14 exécutés. Les stages 11 et 12 sont ignorés car leurs résultats (fichiers de shuffle et partitions en cache, point vert dans le DAG) existent déjà grâce à un job précédent : Spark ne recalcule pas ce qu'il a déjà produit.

**Pourquoi `reduceByKey` provoque un shuffle.** Les montants d'une même ville sont répartis dans toutes les partitions. Pour faire la somme d'une ville, il faut regrouper toutes ses valeurs sur un même executor. Spark procède en deux temps :
1. **Côté map** : chaque partition fait d'abord une somme locale par ville (*map-side combine*). Puis elle écrit sur disque ses résultats, répartis selon `hash(ville) % nb_partitions`.
2. **Côté reduce** : le stage suivant lit, sur le réseau, les blocs qui le concernent depuis tous les executors, puis termine la somme.

Grâce à la somme locale, chaque partition envoie au plus 10 enregistrements (un par ville) au lieu de milliers. C'est pour cela que `reduceByKey` est bien plus efficace que `groupByKey` : `groupByKey` enverrait chaque montant sur le réseau.

**Remarque sur le parallélisme.** Le `(2)` au début de chaque ligne indique 2 partitions. Par défaut, `textFile` crée `min(defaultParallelism, 2)` partitions, donc seuls 2 des 4 cœurs travaillent. `sc.textFile(chemin, minPartitions=4)` utiliserait tout le cluster.

## 5. Tolérance aux pannes grâce au lineage

Un RDD ne stocke pas ses données de façon durable. Il garde sa **recette** : le lineage, c'est-à-dire la liste des transformations depuis la source. Si un executor tombe en panne et perd des partitions, le Driver relance seulement les tasks nécessaires pour recalculer ces partitions à partir de leurs parents :
- **Partition perdue après une transformation étroite** (`map`, `filter`) : Spark relit le morceau du fichier dans MinIO et rejoue les fonctions.
- **Partition perdue en cache** (`completed_uniques`) : Spark la recalcule à partir du lineage.
- **Fichiers de shuffle perdus** : Spark relance les tasks *map* du stage précédent.

Les données d'entrée sont stockées de façon durable (MinIO) et les transformations sont déterministes. Le recalcul donne donc le même résultat, sans réplication des données intermédiaires.

## 6. Temps mesurés (pour la comparaison de la Partie 3)

Temps de l'exécution du Jalon 1 (voir `captures/p2_temps_rdd_complet.png`) ; ils varient d'un lancement à l'autre.

| Calcul | Temps |
|---|---:|
| Moyenne par ville (`aggregateByKey`, données en cache) | 1,64 s |
| Top 5 commerçants (avec jointure) | 1,45 s |
| Chaîne complète RDD, lecture + calcul (cellule 8) | 2,20 s |
