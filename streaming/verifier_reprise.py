"""Verifie que Silver n'a rien perdu (compare a Bronze) et mesure la latence Kafka -> Bronze.
Lecture seule. Lancer : docker compose exec jupyter /opt/spark/bin/spark-submit streaming/verifier_reprise.py
"""
import json
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.appName("SahlPay-Verification")
         .config("spark.sql.shuffle.partitions", "4").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
CK = "s3a://lake/checkpoints/silver_clean/"


def fichiers(dossier):
    return {int(p.split("/")[-1]): txt for p, txt in spark.sparkContext.wholeTextFiles(CK + dossier).collect()
            if p.split("/")[-1].isdigit()}


dernier = max(fichiers("commits"))     # dernier batch Silver termine
fin = json.loads(fichiers("offsets")[dernier].splitlines()[-1])["transactions"]
print(f"RESULTAT dernier batch Silver : {dernier}, offsets de fin : {fin}")

bronze = spark.read.json("s3a://lake/bronze/transactions_raw/").select(
    "raw", "partition", "offset", F.col("kafka_time").cast("timestamp").alias("kafka_time"),
    F.col("_metadata.file_modification_time").alias("ecrit"), F.col("_metadata.file_path").alias("fichier"))

limite = F.lit(False)
for p, o in fin.items():
    limite = limite | ((F.col("partition") == int(p)) & (F.col("offset") < o))
lus = bronze.filter(limite).cache()

for r in lus.groupBy("partition").agg(F.countDistinct("offset").alias("n"), F.min("offset").alias("mini")).orderBy("partition").collect():
    print(f"RESULTAT partition {r['partition']} : {r['n']} offsets sur {fin[str(r['partition'])]} attendus, depuis {r['mini']}")

ev = lus.select(F.get_json_object("raw", "$.tx_id").alias("tx_id"), F.get_json_object("raw", "$.status").alias("status"),
                (F.col("kafka_time").cast("double")
                 - F.to_timestamp(F.get_json_object("raw", "$.event_time")).cast("double")).alias("retard_s"))
attendus = ev.groupBy("tx_id", "status").agg(F.min("retard_s").alias("retard_s"))
silver = spark.read.parquet("s3a://lake/silver/transactions_clean/").select("tx_id", "status")
absents = attendus.join(silver, ["tx_id", "status"], "left_anti").cache()
print(f"RESULTAT (tx_id, status) distincts attendus : {attendus.count()}, dans Silver : {silver.count()}")
r = absents.agg(F.count("*").alias("n"), F.min("retard_s").alias("mini"), F.max("retard_s").alias("maxi"),
                F.count(F.when(F.col("retard_s") <= 540, 1)).alias("peu")).first()
print(f"RESULTAT absents de Silver : {r['n']} (retard min {r['mini']} s, max {r['maxi']} s, retard <= 9 min : {r['peu']})")

# latence : heure d'ecriture du fichier Bronze - heure d'arrivee dans Kafka, hors gros batches de rattrapage
petits = bronze.groupBy("fichier").count().filter("count <= 1000").select("fichier")
lat = bronze.join(petits, "fichier").select((F.col("ecrit").cast("double") - F.col("kafka_time").cast("double")).alias("s"))
m = lat.approxQuantile("s", [0.5], 0.01)[0]   # mediane seulement : les rattrapages apres redemarrage faussent les extremes
print(f"RESULTAT latence Kafka -> Bronze : mediane {m:.1f} s sur {lat.count()} messages")
spark.stop()
