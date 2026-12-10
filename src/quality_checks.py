"""Rapport qualité (avec exemples réels), quarantaine et contrôles automatiques.

À lancer après clean_silver.py. Le script s'arrête avec un code d'erreur si un contrôle échoue.
Écrit quarantine/transactions et gold/quality_report.
"""
import os
import sys

from pyspark.sql import functions as F

from spark_session import get_spark

BASE = os.environ.get("BASE", "data")
MIN_SILVER = int(os.environ.get("MIN_SILVER", "35000"))
MAX_REJETS_PCT = float(os.environ.get("MAX_REJETS_PCT", "1.0"))

spark = get_spark("quality-checks")
raw = spark.read.csv(f"{BASE}/bronze/transactions.csv", header=True)
uniques = raw.dropDuplicates().cache()
rejets = uniques.filter(F.col("amount").isNull()).withColumn("motif", F.lit("montant manquant"))
minuscules = uniques.filter(F.col("country") != F.upper("country"))
silver = spark.read.parquet(f"{BASE}/silver/transactions").cache()
n_raw, n_uniques, n_rejets = raw.count(), uniques.count(), rejets.count()
n_min, n_silver = minuscules.count(), silver.count()

rapport = spark.createDataFrame([
    ("lignes brutes", n_raw, "aucun"),
    ("doublons exacts", n_raw - n_uniques, "supprimés (dropDuplicates)"),
    ("montants manquants", n_rejets, "exclus du silver, gardés en quarantaine"),
    ("pays en minuscules", n_min, "mis en majuscules (upper)"),
    ("lignes silver", n_silver, "conservées")], ["controle", "lignes", "traitement"])
print("=== QUALITÉ DES DONNÉES ===")
rapport.show(truncate=False)

ordre = F.col("tx_id").cast("int")
print("exemples de doublons exacts :")
raw.groupBy(raw.columns).count().filter("count > 1").orderBy(ordre).show(3, truncate=False)
print("exemples de montants manquants :")
rejets.drop("motif").orderBy(ordre).show(3, truncate=False)
print("exemples de pays en minuscules :")
minuscules.orderBy(ordre).show(3, truncate=False)

vides = " OR ".join(f"{c} IS NULL" for c in silver.columns)
pct = 100 * n_rejets / n_uniques
ids = silver.select("tx_id").distinct().count()
n_vides = silver.filter(vides).count()
n_negatifs = silver.filter("amount <= 0").count()
n_pays = silver.filter(~F.col("country").rlike("^[A-Z]{2}$")).count()
controles = [
    ("assez de lignes silver", n_silver >= MIN_SILVER, f"{n_silver} (min {MIN_SILVER})"),
    ("silver = brut - doublons - rejets", n_silver == n_uniques - n_rejets,
     f"{n_raw} - {n_raw - n_uniques} - {n_rejets} = {n_uniques - n_rejets}"),
    ("part en quarantaine", pct <= MAX_REJETS_PCT, f"{pct:.2f} % (max {MAX_REJETS_PCT} %)"),
    ("tx_id uniques", ids == n_silver, f"{ids} distincts"),
    ("aucune valeur manquante", n_vides == 0, f"{n_vides} ligne(s)"),
    ("montants strictement positifs", n_negatifs == 0, f"{n_negatifs} ligne(s)"),
    ("pays sur 2 majuscules", n_pays == 0, f"{n_pays} ligne(s)"),
]
print("=== CONTRÔLES QUALITÉ AUTOMATIQUES ===")
for nom, ok, detail in controles:
    print(f"{'OK   ' if ok else 'ÉCHEC'} {nom:34s} {detail}")
if not all(ok for _, ok, _ in controles):
    spark.stop()
    sys.exit("ARRÊT : un contrôle qualité a échoué.")

rejets.write.mode("overwrite").parquet(f"{BASE}/quarantine/transactions")
rapport.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{BASE}/gold/quality_report")
print(f"écrit : {BASE}/quarantine/transactions et {BASE}/gold/quality_report")
spark.stop()
