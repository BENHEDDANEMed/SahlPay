# SahlPay — Plateforme Big Data (EMSI, Écosystème Big Data 2)

## Versions
| Composant | Version | Image Docker |
|---|---|---|
| Spark | 3.5.8 (Scala 2.12, Java 17) | spark:3.5.8-scala2.12-java17-python3-ubuntu |
| Kafka | 3.9.1, mode KRaft | apache/kafka:3.9.1 |
| MinIO | dernière version communautaire | cgr.dev/chainguard/minio |
| Jupyter | JupyterLab 4 sur l'image Spark | ./jupyter/Dockerfile |
| hadoop-aws / spark-sql-kafka / delta-spark / graphframes | 3.3.4 / 3.5.8 / 3.3.2 / 0.9.2 | jupyter/spark-defaults.conf (+ graphframes-py dans jupyter/Dockerfile) |

## Lancement
```
docker compose up -d --build
docker compose ps
```

| Interface | Adresse |
|---|---|
| Spark Master UI | http://localhost:8080 |
| Spark UI de l'application | http://localhost:4040 |
| JupyterLab | http://localhost:8888 |
| Console MinIO | http://localhost:9001 (minioadmin / minioadmin123) |

Depuis les conteneurs : Kafka = kafka:9092, MinIO = http://minio:9000.
Depuis le PC : Kafka = localhost:9094.

## Commandes utiles
```
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic transactions
docker compose run --rm mc ls --recursive local/lake/
docker compose stop      # pause sans perdre les données
```
Attention : `docker compose down` supprime les messages Kafka.

## Avancement
| Partie | Responsable | État |
|---|---|---|
| 1. Cluster | A | terminé |
| 2. RDD | B | terminé |
| 3. DataFrames / SQL | C | terminé |
| 4. Streaming | A | terminé (notebook + streaming/partie4_console.py) |
| 5. Production | B | terminé (notebook partie5_production) |
| 6. Graphes | C | terminé (notebook partie6_graphframes + graphx/Partie6GraphX.scala) |

## Jalon 2 : lancer les parties 4 et 5
Toujours **un seul producer à la fois** (deux producers en parallèle réutilisent les mêmes `tx_id`).
```
# 1. envoyer des transactions en temps réel (20/s pendant 10 min)
docker compose exec -d jupyter python3 producer/producer.py --mode kafka --rate 20 --duration 1800
# 2. Partie 4 : sink console, 3 modes : brut (append), complete, watermark (update)
docker compose exec jupyter /opt/spark/bin/spark-submit streaming/partie4_console.py brut
docker compose exec jupyter /opt/spark/bin/spark-submit streaming/partie4_console.py complete
docker compose exec jupyter /opt/spark/bin/spark-submit streaming/partie4_console.py watermark
# 3. Partie 4 et 5 : ouvrir dans Jupyter notebooks/partie4_streaming.ipynb puis partie5_production.ipynb
# 4. Contenu du lac
docker compose run --rm mc ls --recursive local/lake/ | grep -v _spark_metadata | tail -30
```
| Couche | Chemin | Format |
|---|---|---|
| Bronze (flux) | `lake/bronze/transactions_raw/` | JSON brut + partition/offset Kafka |
| Silver (flux) | `lake/silver/transactions_clean/` | Parquet par ville et date, sans doublons, enrichi |
| Gold | `lake/gold/kpi_city_10min/` | Delta Lake, KPI par ville et fenêtre de 10 min |
| Checkpoints | `lake/checkpoints/{bronze_raw,silver_clean,gold_kpi_city}/` | offsets + état |

Réglage important : `spark.sql.shuffle.partitions = 4` en Partie 5 (200 par défaut = des milliers de petits fichiers).
Il est mémorisé dans le checkpoint : pour le changer, supprimer les checkpoints et sorties de la Partie 5.

## Partie 6 : graphes
Après une modification de `jupyter/Dockerfile` : `docker compose up -d --build jupyter`.
```
# 1. Python / GraphFrames : ouvrir notebooks/partie6_graphframes.ipynb (motifs, cas inhabituels, exports)
# 2. Scala / GraphX : degrés, composantes connexes, PageRank (lit les exports du notebook)
docker compose exec jupyter /opt/spark/bin/spark-shell -i graphx/Partie6GraphX.scala
```
Sorties dans `lake/gold/graph_analysis/` : `cas_inhabituels` (partitionné par `cas`), `sommets`, `aretes`, `degres_p2p_graphframes`, `graphx_pagerank`, `graphx_composantes` (Parquet).

Vérifier « sans perte » et la latence après la Partie 5 :
```
docker compose exec jupyter /opt/spark/bin/spark-submit streaming/verifier_reprise.py
```

## Crédits

Projet d'équipe — dépôt : [BENHEDDANEMed/SahlPay](https://github.com/BENHEDDANEMed/SahlPay).
Contributeurs : BENHEDDANEMed ([@BENHEDDANEMed](https://github.com/BENHEDDANEMed)), Zineb BAQLOUL ([@BAQLOULZINEB](https://github.com/BAQLOULZINEB)).
