"""Les 3 règles avec deux réglages : précision, rappel, f1 et coût métier.

À lancer après fraud_pipeline.py. Écrit gold/scored_transactions (réglage final),
gold/metrics_reglages et gold/recall_by_type.
"""
import os

from pyspark.sql import functions as F

from regles import REGLAGES, ajoute_regles, lire_labels, lire_silver
from spark_session import get_spark

BASE = os.environ.get("BASE", "data")
COUT_FP, COUT_FN = 5, 100  # euros : client bloqué à tort / fraude manquée
DETECTEURS = [("rafale", "r_rafale = 1"), ("voyage", "r_voyage = 1"),
              ("montant", "r_montant = 1"), ("score >= 1", "score >= 1"),
              ("score >= 2", "score >= 2")]

spark = get_spark("evaluation")
silver = lire_silver(spark, BASE).cache()
labels = lire_labels(spark, BASE)


def evalue(feat):
    return (feat.join(labels, "tx_id", "left").fillna(0, ["vraie_fraude"])
            .fillna("aucune", ["fraud_type"]))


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
            .agg(F.count("*").alias("fraudes"), F.sum("r_rafale").alias("rafale"),
                 F.sum("r_voyage").alias("voyage"), F.sum("r_montant").alias("montant"),
                 F.sum((F.col("score") >= 1).cast("int")).alias("score_1"))
            .orderBy("fraud_type"))

ev.write.mode("overwrite").parquet(f"{BASE}/gold/scored_transactions")
for nom, table in [("metrics_reglages", metrics), ("recall_by_type", par_type)]:
    table.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{BASE}/gold/{nom}")

print(f"fraudes présentes dans le silver : {total}")
print("réglages (seuil rafale, seuil montant, délai voyage s) :", REGLAGES)
print(f"=== PRÉCISION, RAPPEL, COÛT (FP = {COUT_FP} EUR, fraude manquée = {COUT_FN} EUR) ===")
metrics.show(truncate=False)
print("=== FRAUDES DÉTECTÉES PAR TYPE (réglage final) ===")
par_type.show(truncate=False)

# Contrôle de cohérence avec le gold écrit par fraud_pipeline.py
reference = {r["regle"]: (r["alertes"], r["vrais_positifs"])
             for r in spark.read.parquet(f"{BASE}/gold/fraud_metrics").collect()}
ici = {l[1]: (l[2], l[3]) for l in lignes if l[0] == "initial"}
verdict = "IDENTIQUE" if ici == reference else f"ECART : {ici} / {reference}"
print("réglage initial contre gold/fraud_metrics (fraud_pipeline.py) :", verdict)

sans = evalue(ajoute_regles(silver, *REGLAGES["final"], corrige_null=False))
vu_sans = sans.filter("score >= 1 AND vraie_fraude = 1").count()
vu_avec = ev.filter("score >= 1 AND vraie_fraude = 1").count()
print(f"bug évité : sans fillna(0), {vu_avec - vu_sans} fraudes disparaîtraient "
      f"(rappel {vu_sans / total:.3f} au lieu de {vu_avec / total:.3f})")
spark.stop()
