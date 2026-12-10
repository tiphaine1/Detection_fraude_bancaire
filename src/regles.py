"""Les 3 règles de fraud_pipeline.py, rendues paramétrables pour comparer des réglages.

Mêmes fenêtres, même médiane (percentile_approx), même ratio arrondi à 2 décimales.
evaluation.py vérifie que le réglage "initial" redonne exactement gold/fraud_metrics.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

# (seuil rafale, seuil montant, délai voyage en secondes)
REGLAGES = {"initial": (5, 8, 3600), "final": (5, 10, 1800)}
COLONNES = ["r_rafale", "r_voyage", "r_montant"]


def lire_silver(spark, base):
    return (spark.read.parquet(f"{base}/silver/transactions")   # écrit par clean_silver.py
            .withColumn("tx_id", F.col("tx_id").cast("int"))
            .withColumn("card_id", F.col("card_id").cast("int")))


def lire_labels(spark, base):
    return (spark.read.csv(f"{base}/bronze/labels.csv", header=True)
            .withColumn("tx_id", F.col("tx_id").cast("int"))
            .withColumn("vraie_fraude", F.lit(1)))


def ajoute_regles(silver, seuil_rafale=5, seuil_montant=10, delai_voyage=1800,
                  corrige_null=True):
    ts = F.col("ts").cast("long")
    carte = Window.partitionBy("card_id")
    w_ordre = carte.orderBy(ts, "tx_id")                       # ordre déterministe
    w_10min = carte.orderBy(ts).rangeBetween(-600, 600)
    feat = (silver
            .withColumn("nb_10min", F.count("*").over(w_10min))
            .withColumn("prev_country", F.lag("country").over(w_ordre))
            .withColumn("sec_depuis_prec", ts - F.lag(ts).over(w_ordre))
            .withColumn("mediane_carte", F.percentile_approx("amount", 0.5).over(carte))
            .withColumn("ratio_montant", F.round(F.col("amount") / F.col("mediane_carte"), 2))
            .withColumn("r_rafale", (F.col("nb_10min") >= seuil_rafale).cast("int"))
            .withColumn("r_voyage", ((F.col("country") != F.col("prev_country"))
                                     & (F.col("sec_depuis_prec") < delai_voyage)
                                     & (F.col("channel") == "en_ligne")).cast("int"))
            .withColumn("r_montant", (F.col("ratio_montant") >= seuil_montant).cast("int")))
    # 1re transaction d'une carte : pas de précédente, donc r_voyage = NULL.
    # Sans fillna, score = 1 + NULL = NULL et la fraude disparaît sans erreur.
    if corrige_null:
        feat = feat.fillna(0, COLONNES)
    return feat.withColumn("score", sum(F.col(c) for c in COLONNES))
