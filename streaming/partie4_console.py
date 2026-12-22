"""Partie 4 - Structured Streaming : comptage en direct par ville et statut (sink console).

Lancer (le producer doit envoyer des evenements dans Kafka en meme temps) :
    docker compose exec jupyter /opt/spark/bin/spark-submit streaming/partie4_console.py
Arret automatique apres DUREE secondes (ou Ctrl+C).
"""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

DUREE = 90  # secondes d'execution, assez pour voir plusieurs micro-batches

spark = SparkSession.builder.appName("SahlPay-Partie4-Console").getOrCreate()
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

# Comptage par fenetre de 5 min, ville et statut.
# Watermark 10 min : on accepte les evenements en retard de 10 min maximum,
# ensuite Spark ferme la fenetre et libere la memoire.
comptage = (tx.withWatermark("event_time", "10 minutes")
              .groupBy(F.window("event_time", "5 minutes"), "city", "status")
              .count())

# 3) SINK : la console, toutes les 10 secondes (un micro-batch = un tableau)
requete = (comptage.writeStream
           .outputMode("update")          # n'affiche que les lignes qui ont change
           .format("console")
           .option("truncate", False)
           .option("numRows", 15)
           .trigger(processingTime="10 seconds")
           .start())

requete.awaitTermination(DUREE)
requete.stop()
spark.stop()
