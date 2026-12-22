"""Partie 4 - Structured Streaming : affichage en direct (sink console).

Lancer (le producer doit envoyer des evenements dans Kafka en meme temps) :
    docker compose exec jupyter /opt/spark/bin/spark-submit streaming/partie4_console.py [mode]
    brut      : le flux brut, une ligne par evenement (outputMode append)
    complete  : nombre par ville et statut (outputMode complete)
    watermark : comptage par fenetre de 5 min avec watermark (outputMode update) - defaut
Arret automatique apres DUREE secondes (ou Ctrl+C).
"""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

import sys

MODE = sys.argv[1] if len(sys.argv) > 1 else "watermark"
DUREE = 180  # secondes : le demarrage des executeurs prend deja environ 1 min

spark = (SparkSession.builder.appName("SahlPay-Partie4-Console")
         .config("spark.sql.shuffle.partitions", "4")  # 4 coeurs (200 par defaut = micro-batches trop lents)
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# Meme schema qu'en Partie 3
schema_tx = StructType([
    StructField("tx_id", StringType()),      StructField("type", StringType()),
    StructField("payer_wallet", StringType()), StructField("payee_id", StringType()),
    StructField("device_id", StringType()),  StructField("city", StringType()),
    StructField("channel", StringType()),    StructField("status", StringType()),
    StructField("amount_mad", DoubleType()), StructField("event_time", TimestampType()),
])

# 1) SOURCE : le topic Kafka, lu en continu (seulement les nouveaux messages)
brut = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "transactions")
        .option("startingOffsets", "latest")
        .load())

# 2) TRANSFORMATION : bytes -> texte JSON -> colonnes
tx = (brut.select(F.from_json(F.col("value").cast("string"), schema_tx,
                              {"timestampFormat": "yyyy-MM-dd'T'HH:mm:ssX"}).alias("e"))
          .select("e.*"))

if MODE == "brut":
    # flux brut : aucune agregation, donc seulement les nouvelles lignes (append)
    sortie, mode = tx, "append"
elif MODE == "complete":
    # tout le tableau ville x statut est reaffiche a chaque micro-batch
    sortie, mode = tx.groupBy("city", "status").count().orderBy("city", "status"), "complete"
else:
    # Watermark 10 min : on accepte les evenements en retard de 10 min environ,
    # ensuite Spark ferme la fenetre et libere la memoire.
    # (en mode complete le watermark ne supprime rien : d'ou le mode update ici)
    sortie = (tx.withWatermark("event_time", "10 minutes")
                .groupBy(F.window("event_time", "5 minutes"), "city", "status")
                .count())
    mode = "update"

# 3) SINK : la console, toutes les 10 secondes (un micro-batch = un tableau)
requete = (sortie.writeStream
           .outputMode(mode)
           .format("console")
           .option("truncate", False)
           .option("numRows", 60 if MODE == "complete" else 15)
           .trigger(processingTime="10 seconds")
           .start())

requete.awaitTermination(DUREE)
if MODE == "watermark":
    ecartes = sum(op.get("numRowsDroppedByWatermark", 0)
                  for p in requete.recentProgress for op in p["stateOperators"])
    print(f"Lignes ecartees par le watermark : {ecartes}")
requete.stop()
spark.stop()
