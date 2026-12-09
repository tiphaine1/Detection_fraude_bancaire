"""Pipeline Spark : bronze -> silver (+ quarantaine, contrôles) -> gold (scores, métriques)."""
import os
import sys
import time

from pyspark.sql import functions as F

from quality_checks import controle
from regles import REGLAGES, ajoute_regles
from spark_session import get_spark

BASE = os.environ.get("BASE", "data")
COUT_FP, COUT_FN = 5, 100  # euros : client bloqué à tort / fraude manquée
DETECTEURS = [("rafale", "r_rafale = 1"), ("voyage", "r_voyage = 1"),
              ("montant", "r_montant = 1"), ("rond", "r_rond = 1"),
              ("score >= 1", "score >= 1"), ("score >= 2", "score >= 2")]

spark = get_spark("fraud-pipeline")
debut = time.time()

# ---------- BRONZE -> SILVER ----------
raw = spark.read.csv(f"{BASE}/bronze/transactions.csv", header=True)
sans_doublon = raw.dropDuplicates().cache()
typed = (sans_doublon
         .withColumn("tx_id", F.col("tx_id").cast("int"))
         .withColumn("card_id", F.col("card_id").cast("int"))
         .withColumn("ts", F.to_timestamp("ts"))
         .withColumn("amount", F.col("amount").cast("double"))
         .withColumn("country", F.upper("country")))
silver = typed.filter(F.col("amount").isNotNull()).cache()
rejets = (typed.filter(F.col("amount").isNull())
          .withColumn("motif", F.lit("montant manquant")))
minuscules = sans_doublon.filter(F.col("country") != F.upper("country"))
n_raw, n_dedup = raw.count(), sans_doublon.count()
n_rejets, n_silver, n_min = rejets.count(), silver.count(), minuscules.count()

qualite = spark.createDataFrame([
    ("lignes brutes", n_raw, "aucun"),
    ("doublons exacts", n_raw - n_dedup, "supprimés (dropDuplicates)"),
    ("montants manquants", n_rejets, "mis en quarantaine"),
    ("pays en minuscules", n_min, "mis en majuscules (upper)"),
    ("lignes silver", n_silver, "conservées")], ["controle", "lignes", "traitement"])
print("=== QUALITÉ DES DONNÉES ===")
qualite.show(truncate=False)

ordre = F.col("tx_id").cast("int")
print("exemples de doublons exacts :")
raw.groupBy(raw.columns).count().filter("count > 1").orderBy(ordre).show(3, truncate=False)
print("exemples de montants manquants :")
rejets.drop("motif").orderBy("tx_id").show(3, truncate=False)
print("exemples de pays en minuscules :")
minuscules.orderBy(ordre).show(3, truncate=False)

if not controle(silver, n_silver, n_rejets):
    spark.stop()
    sys.exit("Pipeline arrêté : un contrôle qualité a échoué, rien n'a été écrit.")

silver.write.mode("overwrite").parquet(f"{BASE}/silver/transactions")
rejets.write.mode("overwrite").parquet(f"{BASE}/quarantine/transactions")

# ---------- SILVER -> GOLD ----------
labels = (spark.read.csv(f"{BASE}/bronze/labels.csv", header=True)
          .withColumn("tx_id", F.col("tx_id").cast("int"))
          .withColumn("vraie_fraude", F.lit(1)))


def evalue(feat):
    return feat.join(labels, "tx_id", "left").fillna(0, ["vraie_fraude"])


lignes = []
for reglage, seuils in REGLAGES.items():
    ev = evalue(ajoute_regles(silver, *seuils)).cache()
    total = ev.filter("vraie_fraude = 1").count()
    for nom, condition in DETECTEURS:
        r = ev.filter(condition).agg(F.count("*"), F.sum("vraie_fraude")).first()
        n, vp = r[0], int(r[1] or 0)
        precision = vp / n if n else 0.0
        rappel = vp / total
        f1 = 2 * precision * rappel / (precision + rappel) if vp else 0.0
        cout = COUT_FP * (n - vp) + COUT_FN * (total - vp)
        lignes.append((reglage, nom, n, vp, n - vp, round(precision, 3),
                       round(rappel, 3), round(f1, 3), cout))

colonnes = ["reglage", "regle", "alertes", "VP", "FP", "precision", "rappel", "f1", "cout_eur"]
metrics = spark.createDataFrame(lignes, colonnes)
par_type = (ev.filter("vraie_fraude = 1").groupBy("fraud_type")
            .agg(F.count("*").alias("fraudes"),
                 F.sum("r_rafale").alias("rafale"), F.sum("r_voyage").alias("voyage"),
                 F.sum("r_montant").alias("montant"), F.sum("r_rond").alias("rond"),
                 F.sum((F.col("score") >= 1).cast("int")).alias("score_1"))
            .orderBy("fraud_type"))

ev.write.mode("overwrite").parquet(f"{BASE}/gold/scored_transactions")
(ev.filter("score >= 1")
   .select("tx_id", "card_id", "ts", "country", "channel", "amount", "r_rafale",
           "r_voyage", "r_montant", "r_rond", "score", "vraie_fraude")
   .write.mode("overwrite").parquet(f"{BASE}/gold/fraud_alerts"))
for nom, table in [("metrics", metrics), ("quality_report", qualite),
                   ("recall_by_type", par_type)]:
    table.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{BASE}/gold/{nom}")

# ---------- AFFICHAGE DES RÉSULTATS ----------
print(f"fraudes présentes dans le silver : {total}")
print(f"=== PRÉCISION, RAPPEL, COÛT (FP = {COUT_FP} EUR, fraude manquée = {COUT_FN} EUR) ===")
metrics.show(truncate=False)
print("=== FRAUDES DÉTECTÉES PAR TYPE (réglage final) ===")
par_type.show(truncate=False)

sans_fix = evalue(ajoute_regles(silver, *REGLAGES["final"], corrige_null=False))
vu_sans = sans_fix.filter("score >= 1 AND vraie_fraude = 1").count()
vu_avec = ev.filter("score >= 1 AND vraie_fraude = 1").count()
print(f"bug évité : sans fillna(0), {vu_avec - vu_sans} fraudes disparaîtraient "
      f"(rappel {vu_sans / total:.3f} au lieu de {vu_avec / total:.3f})")
couts = {l[0]: l[8] for l in lignes if l[1] == "score >= 1"}
print("coût du score >= 1 : " + ", ".join(f"{k} = {v} EUR" for k, v in couts.items()))
print(f"durée totale : {time.time() - debut:.1f} s "
      f"(shuffle partitions = {spark.conf.get('spark.sql.shuffle.partitions')})")
spark.stop()
