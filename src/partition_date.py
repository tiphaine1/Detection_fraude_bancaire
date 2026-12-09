"""Extra : silver partitionné par jour, et mesure de la lecture d'une seule journée.

Usage (après fraud_pipeline.py) : BASE=$S3A python src/partition_date.py
"""
import os
import time

from pyspark.sql import functions as F

from spark_session import get_spark

BASE = os.environ.get("BASE", "data")
JOUR = os.environ.get("JOUR", "2025-09-15")
spark = get_spark("partition-date")
SIMPLE = f"{BASE}/silver/transactions"
PAR_JOUR = f"{BASE}/silver/transactions_par_jour"

(spark.read.parquet(SIMPLE).withColumn("jour", F.to_date("ts")).repartition("jour")
 .write.mode("overwrite").partitionBy("jour").parquet(PAR_JOUR))


def taille_ko(chemin):
    jvm = spark.sparkContext._jvm
    p = jvm.org.apache.hadoop.fs.Path(chemin)
    fs = p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    return fs.getContentSummary(p).getLength() / 1024


def lecture(chemin, filtre):
    durees = []
    for _ in range(5):
        debut = time.time()
        r = spark.read.parquet(chemin).filter(filtre).agg(F.count("*"), F.sum("amount")).first()
        durees.append(time.time() - debut)
    return r[0], sorted(durees)[2]  # médiane de 5 essais


n1, t1 = lecture(SIMPLE, F.to_date("ts") == F.lit(JOUR))
n2, t2 = lecture(PAR_JOUR, F.col("jour") == F.lit(JOUR))
plan = (spark.read.parquet(PAR_JOUR).filter(F.col("jour") == F.lit(JOUR))
        ._jdf.queryExecution().executedPlan().toString())
filtre = plan[plan.find("PartitionFilters"):].split("], ")[0] + "]"

print(f"=== LECTURE DE LA SEULE JOURNÉE DU {JOUR} (médiane de 5 essais) ===")
print(f"silver simple    : {n1} lignes, {t1:.2f} s, données parcourues {taille_ko(SIMPLE):.0f} Ko")
print(f"silver par jour  : {n2} lignes, {t2:.2f} s, données parcourues "
      f"{taille_ko(f'{PAR_JOUR}/jour={JOUR}'):.0f} Ko")
print("plan Spark :", filtre[:150])
spark.stop()
