# Partie 6 — Analyse de graphes (GraphFrames et GraphX)

Notebook : `notebooks/partie6_graphframes.ipynb`. Code Scala : `graphx/Partie6GraphX.scala`.
Données : couche Silver historique (49 054 événements, graine 42).

## 1. Modèle du graphe

| Sommet | Nombre | Arête | Sens | Nombre |
|---|---:|---|---|---:|
| wallet | 3 057 | `USES_DEVICE` | wallet → téléphone | 3 456 |
| téléphone | 3 416 | `TRANSFERS_TO` | wallet → wallet | 3 766 |
| commerçant | 300 | `PAYS` | wallet → commerçant | 10 574 |

Chaque arête porte le nombre de transactions et le montant total. Les sommets sont construits depuis les données et le référentiel, pas depuis les arêtes : le contrôle des arêtes orphelines a donc un sens (0 trouvée).

## 2. Motifs GraphFrames

- **Téléphone partagé** `(a)->(t); (b)->(t)` : 3 téléphones avec 13, 14 et 16 wallets (les autres en ont 1).
- **Transferts circulaires** : 4 boucles de 3 ou 4 wallets.
- **Chaîne** wallet → wallet → commerçant : 12 715 chaînes. C'est un comportement normal, pas un signal.
- **Comptes collecteurs** : 3 wallets avec 37 à 42 envoyeurs et un montant moyen de 27 à 31 MAD (médiane : 1 envoyeur).

## 3. GraphX

- `VertexId` : rang de l'identifiant dans l'ordre alphabétique (`Long` stable).
- **Degrés** : les plus élevés sont des commerçants (60 liens), ce qui est normal.
- **Composantes connexes** (virements) : 322 groupes, dont un géant de 2 677 wallets et 275 wallets seuls.
- **PageRank** : W-90058, W-90057 et W-90059 (21,8 ; 19,8 ; 16,2), loin devant le suivant (5,5). Ce sont les 3 collecteurs. La centralité décrit la structure ; elle ne prouve pas une fraude.

## 4. Comparaison GraphX / GraphFrames

Degrés du même sous-graphe de virements : 2 782 wallets, **0 différence**. Temps : GraphX 0,78 s, GraphFrames 2,55 s (une seule mesure ; le graphe GraphX est déjà en cache, la comparaison reste indicative).

| | GraphFrames | GraphX |
|---|---|---|
| Langage | PySpark, DataFrames | Scala, RDD |
| Points forts | motifs `find()`, optimisation Catalyst | algorithmes itératifs, API bas niveau |
| Identifiants | texte | `Long` |

## 5. Seuils, résultats et limites

| Cas | Seuil | Injectés retrouvés | Faux positifs |
|---|---|---|---:|
| Téléphone partagé | ≥ 5 wallets | 3/3 | 0 |
| Transfert circulaire | cycle de 3 ou 4 | 4/4 | 0 |
| Compte collecteur | ≥ 20 envoyeurs et moyenne < 50 MAD | 3/3 | 0 |
| Petit groupe isolé | composante de 3 à 100 wallets | 11 signalés (dont les 4 cycles) | 7 |

Limites : les fraudes injectées sont très marquées, les seuils ont été choisis en connaissant les données, et les cycles de plus de 4 wallets ne sont pas cherchés. Un cas signalé demande un contrôle humain.

## 6. Exports et versions

`lake/gold/graph_analysis/` : `cas_inhabituels` (partitionné par `cas`), `sommets`, `aretes`, `degres_p2p_graphframes`, `graphx_pagerank`, `graphx_composantes`. Visualisation : `rapport/captures/p6_graphe_cas.png`.

Spark 3.5.8, Scala 2.12, Java 17, GraphFrames 0.9.2 (`io.graphframes:graphframes-spark3_2.12:0.9.2` dans `spark-defaults.conf`, `graphframes-py==0.9.2` dans le Dockerfile).
Lancement : `docker compose exec jupyter /opt/spark/bin/spark-shell -i graphx/Partie6GraphX.scala`
