"""Extra : une 4e règle « montant rond répété », testée à part.

Le jeu de données ne contient pas de fraude à montant rond. On en AJOUTE ici, en mémoire
seulement, avec des achats ronds honnêtes pour mesurer les fausses alertes. Rien n'est écrit :
bronze, silver, gold et les résultats principaux ne changent pas. Les chiffres de cette
expérience dépendent entièrement de ces ajouts.
Règle : achat en ligne d'au moins 100 EUR, multiple de 50, et au moins N achats de ce genre
sur la même carte à +/- 24 h.
Usage (après clean_silver.py) : BASE=$S3A python src/regle_montant_rond.py
"""
import os
import random
from datetime import datetime, timedelta, timezone

from pyspark.sql import Window
from pyspark.sql import functions as F

from regles import REGLAGES, ajoute_regles, lire_labels, lire_silver
from spark_session import get_spark

BASE = os.environ.get("BASE", "data")
COUT_FP, COUT_FN = 5, 100
N_FRAUDES, N_SEULS, N_PAIRES, N_TRIPLES = 40, 300, 30, 5
hasard = random.Random(23)
debut = datetime(2025, 9, 1, tzinfo=timezone.utc)

ajouts, types = [], []


def achat(carte, quand, montant, fraude=None):
    tx_id = 1_000_000 + len(ajouts)
    ajouts.append((tx_id, carte, quand, "high-tech", "FR", float(montant), "en_ligne"))
    if fraude:
        types.append((tx_id, fraude, 1))


def instant():
    return debut + timedelta(seconds=hasard.randint(0, 28 * 86400))


# Fraudes : 3 achats du même montant rond, espacés de 1 à 4 h (ni rafale, ni voyage)
for _ in range(N_FRAUDES):
    carte, quand, montant = hasard.randint(1, 2000), instant(), hasard.choice([100, 150, 200])
    for _ in range(3):
        achat(carte, quand, montant, "montant_rond")
        quand += timedelta(seconds=hasard.randint(3600, 4 * 3600))
# Honnêtes (cartes cadeaux, recharges...) : 1 fois, 2 fois ou 3 fois dans la journée
for nombre, repetitions in ((N_SEULS, 1), (N_PAIRES, 2), (N_TRIPLES, 3)):
    for _ in range(nombre):
        carte, quand, montant = hasard.randint(1, 2000), instant(), hasard.choice([100, 150, 200])
        for _ in range(repetitions):
            achat(carte, quand, montant)
            quand += timedelta(hours=hasard.randint(1, 6))

spark = get_spark("regle-montant-rond")
colonnes = ["tx_id", "card_id", "ts", "merchant_cat", "country", "amount", "channel"]
silver = lire_silver(spark, BASE).select(*colonnes)
tout = silver.unionByName(spark.createDataFrame(ajouts, silver.schema))
labels = lire_labels(spark, BASE).select("tx_id", "fraud_type", "vraie_fraude").unionByName(
    spark.createDataFrame(types, "tx_id int, fraud_type string, vraie_fraude int"))

rond = ((F.col("channel") == "en_ligne") & (F.col("amount") >= 100) & (F.col("amount") % 50 == 0))
w_24h = (Window.partitionBy("card_id").orderBy(F.col("ts").cast("long"))
         .rangeBetween(-86400, 86400))
ev = (ajoute_regles(tout, *REGLAGES["final"])
      .withColumn("est_rond", rond.cast("int"))
      .withColumn("nb_ronds_24h", F.sum("est_rond").over(w_24h))
      .join(labels, "tx_id", "left").fillna(0, ["vraie_fraude"])
      .fillna("aucune", ["fraud_type"]).cache())
total = ev.filter("vraie_fraude = 1").count()
total_ronds = ev.filter("fraud_type = 'montant_rond'").count()


def ligne(nom, condition):
    r = ev.filter(condition).agg(
        F.count("*"), F.sum("vraie_fraude"),
        F.sum((F.col("fraud_type") == "montant_rond").cast("int"))).first()
    n, vp, vus = r[0], int(r[1] or 0), int(r[2] or 0)
    precision, rappel = vp / n if n else 0.0, vp / total
    cout = COUT_FP * (n - vp) + COUT_FN * (total - vp)
    return (nom, n, vp, n - vp, round(precision, 3), round(rappel, 3),
            f"{vus}/{total_ronds}", cout)


def regle4(n):
    return f"(est_rond = 1 AND nb_ronds_24h >= {n})"


lignes = [ligne("3 règles", "score >= 1")]
for n in (1, 2, 3):
    lignes.append(ligne(f"4e règle seule, N={n}", regle4(n)))
    lignes.append(ligne(f"3 règles + 4e, N={n}", f"score >= 1 OR {regle4(n)}"))

print("=== EXPÉRIENCE : fraudes à montant rond AJOUTÉES en mémoire (rien n'est écrit) ===")
print(f"ajouts : {N_FRAUDES} séries de 3 achats frauduleux ; achats ronds honnêtes : "
      f"{N_SEULS} seuls, {N_PAIRES} paires, {N_TRIPLES} triplets ({len(ajouts)} lignes en tout)")
print(f"lignes testées : {tout.count()} ; fraudes : {total} dont {total_ronds} à montant rond")
spark.createDataFrame(lignes, ["detecteur", "alertes", "VP", "FP", "precision", "rappel",
                               "ronds_vus", "cout_eur"]).show(truncate=False)
spark.stop()
