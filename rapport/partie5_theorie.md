# Partie 5 — Pipeline de production Spark–Kafka

Code : `notebooks/partie5_production.ipynb`.

## 1. Nettoyage et enrichissement

- `withWatermark` + `dropDuplicatesWithinWatermark(["tx_id","status"])` : même effet que `dropDuplicates` avec watermark, mais la clé est oubliée après le délai, donc la mémoire reste limitée.
- Jointure stream–static avec les 300 commerçants (`left`, car les P2P n'ont pas de commerçant), puis `amount_band`.
- **Silver** : Parquet partitionné par `city` et `event_date`.

## 2. Fenêtres

| Fenêtre | Clé | Indicateurs |
|---|---|---|
| tumbling 10 min | ville | nombre de transactions, montant encaissé |
| sliding 10 min / 5 min | ville | taux de rejet = REJECTED / (COMPLETED + REJECTED) |
| session, inactivité 5 min | `device_id` | durée (dernier − premier événement), nombre de transactions |

Résultat des sessions : les trois téléphones partagés injectés (`D-sh0000` à `D-sh0002`) sont les plus actifs, avec 33 à 64 transactions.

**Gold** : les KPI tumbling en Delta Lake (mode `complete`), avec historique des versions (`DESCRIBE HISTORY`) et lecture d'une ancienne version.

## 3. Reprise après arrêt

Requêtes arrêtées pendant 2 min, producer actif, puis relancées avec les mêmes checkpoints.

| | Lignes Silver | Uniques |
|---|---:|---:|
| Avant l'arrêt | 39 338 | 39 338 |
| Après la reprise | 43 183 | 43 183 |

3 845 nouvelles lignes, **0 doublon**. Le checkpoint `offsets/` contient la position de chaque partition ; au redémarrage, le premier batch Silver a lu le retard accumulé (2 697 lignes).

## 4. Offsets et consumer groups

Spark ne valide **pas** ses offsets dans Kafka : pendant que Spark lit (relevé à 20:59:53), `kafka-consumer-groups.sh --all-groups --describe` ne montre **aucun groupe Spark**, seulement notre groupe témoin (`kafka-console-consumer --group temoin`, 200 messages) avec `CURRENT-OFFSET`, `LOG-END-OFFSET` et `LAG`. La vraie position de Spark est dans le checkpoint.

**Sans perte** (`streaming/verifier_reprise.py`, après la reprise) : au dernier batch Silver (n° 14), les offsets 0 à 14 926, 14 689 et 14 822 sont tous dans Bronze (continus), et les **43 591** couples `(tx_id, status)` distincts correspondants sont **tous** dans Silver (0 absent).

## 5. Exactly-once

1. **Source rejouable** : Kafka permet de relire à partir d'un offset.
2. **Checkpoint** : les offsets de chaque batch sont notés avant le traitement, puis le batch est marqué terminé.
3. **Sink idempotent ou transactionnel** : le sink Parquet (journal `_spark_metadata`) et Delta (journal de transactions) ignorent un batch déjà écrit.

Un sink **console** ne l'offre pas : ce qui est affiché ne peut pas être annulé, donc un batch rejoué s'affiche deux fois.

Limite : en général, un événement plus en retard que le watermark peut être écarté de Silver (il reste dans Bronze). Ce n'est arrivé à aucun événement dans cette exécution.

## 6. Débit, latence et reprise

- Débit d'entrée : 20 événements/s en continu. Rattrapage Bronze : un micro-batch de 27 037 messages traité à environ 4 000 lignes/s.
- Latence Kafka → Bronze : médiane **10.6 s** (déclenchement toutes les 10 s). Le premier batch après un démarrage a pris jusqu'à 42 à 60 s. La latence jusqu'à Silver et Gold (déclenchements de 20 et 30 s) n'a pas été mesurée.
