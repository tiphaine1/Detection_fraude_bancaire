"""Extra : une régression logistique (Spark MLlib) comparée aux règles.

Entraînement sur les cartes paires, test sur les cartes impaires, mêmes variables que les règles.
Usage (après fraud_pipeline.py) : BASE=$S3A python src/mllib_baseline.py
"""
import os

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from spark_session import get_spark

BASE = os.environ.get("BASE", "data")
COUT_FP, COUT_FN = 5, 100
spark = get_spark("mllib-baseline")

df = (spark.read.parquet(f"{BASE}/gold/scored_transactions")
      .withColumn("log_sec", F.log1p(F.least(F.coalesce("sec_depuis_prec", F.lit(2592000)),
                                             F.lit(2592000))))
      .withColumn("change_pays",
                  F.coalesce((F.col("country") != F.col("prev_country")).cast("int"), F.lit(0)))
      .withColumn("en_ligne", (F.col("channel") == "en_ligne").cast("int"))
      .withColumn("label", F.col("vraie_fraude").cast("double")))
variables = ["nb_10min", "ratio_montant", "log_sec", "change_pays", "en_ligne",
             "est_rond", "nb_ronds_24h"]
train = df.filter("card_id % 2 = 0").cache()
test = df.filter("card_id % 2 = 1").cache()

modele = Pipeline(stages=[
    VectorAssembler(inputCols=variables, outputCol="brut"),
    StandardScaler(inputCol="brut", outputCol="features"),
    LogisticRegression(maxIter=100)]).fit(train)
pred = (modele.transform(df)
        .withColumn("proba", vector_to_array("probability")[1]).cache())
train_p, test_p = pred.filter("card_id % 2 = 0"), pred.filter("card_id % 2 = 1")


def cout_de(d, condition):
    r = d.agg(F.sum((F.expr(condition) & (F.col("vraie_fraude") == 0)).cast("int")),
              F.sum((~F.expr(condition) & (F.col("vraie_fraude") == 1)).cast("int"))).first()
    return COUT_FP * r[0] + COUT_FN * r[1]


# Seuil de décision du modèle choisi sur l'entraînement seulement (coût minimal)
seuil = min([0.02, 0.05, 0.1, 0.2, 0.3, 0.4, 0.5],
            key=lambda s: cout_de(train_p, f"proba >= {s}"))
total = test_p.filter("vraie_fraude = 1").count()

lignes = []
for nom, condition in [("règles (score >= 1)", "score >= 1"),
                       ("MLlib, seuil 0.5", "proba >= 0.5"),
                       (f"MLlib, seuil {seuil}", f"proba >= {seuil}")]:
    r = test_p.filter(condition).agg(F.count("*"), F.sum("vraie_fraude")).first()
    n, vp = r[0], int(r[1] or 0)
    precision, rappel = vp / n if n else 0.0, vp / total
    f1 = 2 * precision * rappel / (precision + rappel) if vp else 0.0
    lignes.append((nom, n, vp, n - vp, total - vp, round(precision, 3), round(rappel, 3),
                   round(f1, 3), cout_de(test_p, condition)))

res = spark.createDataFrame(lignes, ["detecteur", "alertes", "VP", "FP", "manquees",
                                     "precision", "rappel", "f1", "cout_eur"])
print(f"=== RÈGLES CONTRE MODÈLE : test sur les cartes impaires ({total} fraudes) ===")
print(f"entraînement : {train.count()} lignes (cartes paires), "
      f"test : {test_p.count()} lignes (cartes impaires)")
res.show(truncate=False)
res.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{BASE}/gold/ml_comparison")
spark.stop()
