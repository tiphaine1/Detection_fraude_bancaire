"""Silver -> Gold : détection de fraude par 3 règles (fonctions de fenêtre Spark)
puis évaluation contre la vérité terrain (labels.csv).

Règles :
  r_rafale  : au moins SEUIL_RAFALE transactions de la même carte dans +/- 10 minutes
  r_voyage  : pays différent de la transaction précédente, moins d'1 h après, achat en ligne
  r_montant : montant >= 8 x la médiane de la carte
  score     : nombre de règles déclenchées (0 à 3)

À lancer après clean_silver.py (depuis src/) :
  BASE=s3a://$LAB_BUCKET_NAME python fraud_pipeline.py
"""
import os

from pyspark.sql import Window
from pyspark.sql import functions as F

from spark_session import get_spark

BASE = os.environ.get("BASE", "data")
SEUIL_RAFALE = int(os.environ.get("SEUIL_RAFALE", "5"))
FENETRE_S = 600          # +/- 10 minutes
DELAI_VOYAGE_S = 3600    # 1 heure
RATIO_MONTANT = 8

spark = get_spark("fraud-pipeline")
silver = (spark.read.parquet(f"{BASE}/silver/transactions")      # écrit par clean_silver.py
          .withColumn("tx_id", F.col("tx_id").cast("int"))
          .withColumn("card_id", F.col("card_id").cast("int")))
print("lignes silver :", silver.count())

# ---------- GOLD : variables calculées par fenêtres sur chaque carte ----------
ts_long = F.col("ts").cast("long")
w_card = Window.partitionBy("card_id").orderBy(ts_long, "tx_id")                  # ordre stable
w_10min = Window.partitionBy("card_id").orderBy(ts_long).rangeBetween(-FENETRE_S, FENETRE_S)
w_all = Window.partitionBy("card_id")

feat = (
    silver
    .withColumn("nb_10min", F.count("*").over(w_10min))
    .withColumn("prev_country", F.lag("country").over(w_card))
    .withColumn("sec_depuis_prec", ts_long - F.lag(ts_long).over(w_card))
    .withColumn("mediane_carte", F.percentile_approx("amount", 0.5).over(w_all))
    .withColumn("ratio_montant", F.round(F.col("amount") / F.col("mediane_carte"), 2))
)

feat = (
    feat
    .withColumn("r_rafale", (F.col("nb_10min") >= SEUIL_RAFALE).cast("int"))
    .withColumn("r_voyage", ((F.col("country") != F.col("prev_country"))
                             & (F.col("sec_depuis_prec") < DELAI_VOYAGE_S)
                             & (F.col("channel") == "en_ligne")).cast("int"))
    .withColumn("r_montant", (F.col("ratio_montant") >= RATIO_MONTANT).cast("int"))
    # 1re transaction d'une carte : pas de précédente -> lag = NULL -> règle = NULL.
    # Sans ce fillna, score = 1 + NULL + 0 = NULL et la fraude est perdue (bug trouvé grâce aux labels).
    .fillna(0, ["r_rafale", "r_voyage", "r_montant"])
    .withColumn("score", F.col("r_rafale") + F.col("r_voyage") + F.col("r_montant"))
)

# ---------- ÉVALUATION CONTRE LA VÉRITÉ TERRAIN ----------
labels = (spark.read.csv(f"{BASE}/bronze/labels.csv", header=True)
          .withColumn("tx_id", F.col("tx_id").cast("int"))
          .withColumn("vraie_fraude", F.lit(1)))
ev = (feat.join(labels, "tx_id", "left")
          .fillna(0, ["vraie_fraude"])
          .fillna("aucune", ["fraud_type"]))
ev.cache()

total_fraudes = ev.filter("vraie_fraude = 1").count()
print("fraudes présentes dans le silver :", total_fraudes)
print("seuil rafale :", SEUIL_RAFALE)

print("\nrappel par type de fraude (score >= 1) :")
(ev.filter("vraie_fraude = 1").groupBy("fraud_type")
   .agg(F.count("*").alias("fraudes"),
        F.sum((F.col("score") >= 1).cast("int")).alias("detectees"))
   .orderBy("fraud_type").show())

metriques = []
for nom, condition in [("rafale", "r_rafale = 1"), ("voyage", "r_voyage = 1"),
                       ("montant", "r_montant = 1"), ("score >= 1", "score >= 1"),
                       ("score >= 2", "score >= 2")]:
    alertes = ev.filter(condition)
    n = alertes.count()
    vp = alertes.filter("vraie_fraude = 1").count()
    precision = vp / n if n else 0.0
    rappel = vp / total_fraudes if total_fraudes else 0.0
    metriques.append((nom, n, vp, n - vp, round(precision, 3), round(rappel, 3)))

print(f"{'regle':12s} {'alertes':>7s} {'VP':>5s} {'FP':>5s} {'precision':>9s} {'rappel':>7s}")
for nom, n, vp, fp, p, r in metriques:
    print(f"{nom:12s} {n:7d} {vp:5d} {fp:5d} {p:9.3f} {r:7.3f}")

print("\nfaux positifs (score >= 1) par règle déclenchée :")
(ev.filter("score >= 1 AND vraie_fraude = 0")
   .agg(F.sum("r_rafale").alias("rafale"), F.sum("r_voyage").alias("voyage"),
        F.sum("r_montant").alias("montant"))
   .show())

# ---------- ÉCRITURE GOLD ----------
(ev.filter("score >= 1")
   .select("tx_id", "card_id", "ts", "country", "channel", "amount", "nb_10min", "ratio_montant",
           "r_rafale", "r_voyage", "r_montant", "score", "vraie_fraude", "fraud_type")
   .write.mode("overwrite").parquet(f"{BASE}/gold/fraud_alerts"))
(spark.createDataFrame(metriques, ["regle", "alertes", "vrais_positifs", "faux_positifs",
                                   "precision", "rappel"])
   .coalesce(1).write.mode("overwrite").parquet(f"{BASE}/gold/fraud_metrics"))
print(f"gold écrit dans {BASE}/gold/fraud_alerts et {BASE}/gold/fraud_metrics")
spark.stop()
