"""Détection au moment du paiement : les 3 règles recalculées avec le passé seulement.

Dans fraud_pipeline.py, deux règles regardent l'avenir :
  - r_rafale compte les transactions de la carte à +/- 10 minutes (donc aussi les suivantes) ;
  - r_montant compare à la médiane de TOUTES les transactions de la carte (futures comprises).
Une banque qui doit accepter ou refuser un paiement ne connaît que le passé. Ici :
  - r_rafale  : au moins SEUIL_RAFALE transactions dans les 10 minutes précédentes (paiement compris) ;
  - r_voyage  : inchangée (elle n'utilise déjà que la transaction précédente) ;
  - r_montant : montant >= RATIO_MONTANT x la médiane des achats PRÉCÉDENTS de la carte,
                seulement si la carte a au moins MIN_HISTO achats précédents.

Le script compare les deux versions (centrée / temps réel) contre labels.csv, balaye le seuil
rafale en temps réel et mesure combien d'achats frauduleux d'une rafale passent avant la 1re alerte.

Lancement (racine du dépôt) :
  BASE=s3a://$LAB_BUCKET_NAME python src/temps_reel.py
  BASE=data python src/temps_reel.py      # sans silver : nettoie bronze/transactions.csv à la volée
"""
import os
import sys

from pyspark.sql import Window
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from spark_session import get_spark  # noqa: E402

BASE = os.environ.get("BASE", "data")
SEUIL_RAFALE = int(os.environ.get("SEUIL_RAFALE", "5"))
FENETRE_S, DELAI_VOYAGE_S, RATIO_MONTANT, MIN_HISTO = 600, 3600, 8, 5
COUT_FP, COUT_FN = 5, 100          # euros : client bloqué à tort / fraude manquée


def lire_silver(spark):
    """Silver écrit par clean_silver.py, sinon même nettoyage refait depuis le CSV bronze."""
    try:
        df = spark.read.parquet(f"{BASE}/silver/transactions")
    except Exception:
        df = (spark.read.csv(f"{BASE}/bronze/transactions.csv", header=True)
              .dropDuplicates()
              .withColumn("amount", F.col("amount").cast("double"))
              .filter(F.col("amount").isNotNull())
              .withColumn("country", F.upper("country"))
              .withColumn("ts", F.to_timestamp("ts")))
    return (df.withColumn("tx_id", F.col("tx_id").cast("int"))
              .withColumn("card_id", F.col("card_id").cast("int")))


def regles(silver, temps_reel, seuil_rafale=SEUIL_RAFALE):
    """Ajoute r_rafale, r_voyage, r_montant et score ; temps_reel=True n'utilise que le passé."""
    ts = F.col("ts").cast("long")
    carte = Window.partitionBy("card_id")
    w_ordre = carte.orderBy(ts, "tx_id")
    if temps_reel:
        w_rafale = carte.orderBy(ts).rangeBetween(-FENETRE_S, 0)
        w_histo = w_ordre.rowsBetween(Window.unboundedPreceding, -1)     # achats précédents
        mediane = F.expr("percentile(amount, 0.5)").over(w_histo)
        assez_histo = F.count("amount").over(w_histo) >= MIN_HISTO
    else:
        w_rafale = carte.orderBy(ts).rangeBetween(-FENETRE_S, FENETRE_S)
        mediane = F.expr("percentile(amount, 0.5)").over(carte)
        assez_histo = F.lit(True)
    return (silver
            .withColumn("nb_10min", F.count("*").over(w_rafale))
            .withColumn("mediane", mediane)
            .withColumn("r_rafale", (F.col("nb_10min") >= seuil_rafale).cast("int"))
            .withColumn("r_voyage", ((F.col("country") != F.lag("country").over(w_ordre))
                                     & (ts - F.lag(ts).over(w_ordre) < DELAI_VOYAGE_S)
                                     & (F.col("channel") == "en_ligne")).cast("int"))
            .withColumn("r_montant", (assez_histo
                                      & (F.col("amount") >= RATIO_MONTANT * F.col("mediane"))).cast("int"))
            # 1re transaction d'une carte : lag et médiane valent NULL -> règle à 0, sinon score NULL
            .fillna(0, ["r_rafale", "r_voyage", "r_montant"])
            .withColumn("score", F.col("r_rafale") + F.col("r_voyage") + F.col("r_montant")))


def mesure(ev, condition, total):
    n, vp = ev.filter(condition).agg(F.count("*"), F.sum("vraie_fraude")).first()
    vp = int(vp or 0)
    precision = vp / n if n else 0.0
    rappel = vp / total
    f1 = 2 * precision * rappel / (precision + rappel) if vp else 0.0
    return n, vp, n - vp, precision, rappel, f1, COUT_FP * (n - vp) + COUT_FN * (total - vp)


def ligne(version, regle, m):
    n, vp, fp, p, r, f1, cout = m
    print(f"{version:11s} {regle:11s} {n:7d} {vp:5d} {fp:5d} {p:9.3f} {r:7.3f} {f1:6.3f} {cout:9d}")


def main():
    spark = get_spark("temps-reel")
    silver = lire_silver(spark)
    labels = (spark.read.csv(f"{BASE}/bronze/labels.csv", header=True)
              .withColumn("tx_id", F.col("tx_id").cast("int"))
              .withColumn("vraie_fraude", F.lit(1)))

    def evalue(temps_reel, seuil=SEUIL_RAFALE, cache=True):
        ev = (regles(silver, temps_reel, seuil).join(labels, "tx_id", "left")
              .fillna(0, ["vraie_fraude"]).fillna("aucune", ["fraud_type"]))
        return ev.cache() if cache else ev

    versions = {"centree": evalue(False), "temps_reel": evalue(True)}
    total = versions["centree"].filter("vraie_fraude = 1").count()
    print(f"lignes silver : {silver.count()} ; fraudes : {total} ; seuil rafale : {SEUIL_RAFALE}")
    print(f"coût : {COUT_FP} EUR par fausse alerte, {COUT_FN} EUR par fraude manquée\n")

    print(f"{'version':11s} {'regle':11s} {'alertes':>7s} {'VP':>5s} {'FP':>5s} "
          f"{'precision':>9s} {'rappel':>7s} {'f1':>6s} {'cout_eur':>9s}")
    for version, ev in versions.items():
        for regle, condition in [("rafale", "r_rafale = 1"), ("voyage", "r_voyage = 1"),
                                 ("montant", "r_montant = 1"), ("score >= 1", "score >= 1")]:
            ligne(version, regle, mesure(ev, condition, total))

    print("\nfraudes détectées par type (score >= 1) :")
    for version, ev in versions.items():
        par_type = (ev.filter("vraie_fraude = 1").groupBy("fraud_type")
                    .agg(F.count("*").alias("n"), F.sum((F.col("score") >= 1).cast("int")).alias("vues"))
                    .orderBy("fraud_type").collect())
        print(f"  {version:11s}", " ; ".join(f"{r['fraud_type']} {r['vues']}/{r['n']}" for r in par_type))

    print("\ntemps réel : seuil rafale -> règle rafale seule, puis score >= 1")
    for seuil in (2, 3, 4, 5):
        ev = evalue(True, seuil, cache=False)        # pas de cache : service à 2 Go
        ligne(f"seuil {seuil}", "rafale", mesure(ev, "r_rafale = 1", total))
        ligne(f"seuil {seuil}", "score >= 1", mesure(ev, "score >= 1", total))

    # Délai de détection : dans chaque rafale frauduleuse, combien d'achats passent avant la 1re alerte ?
    ev = versions["temps_reel"]
    rafales = (ev.filter("vraie_fraude = 1 AND fraud_type = 'rafale'")
               .withColumn("rang", F.row_number().over(
                   Window.partitionBy("card_id").orderBy(F.col("ts").cast("long"), "tx_id"))))
    par_carte = (rafales.groupBy("card_id")
                 .agg(F.count("*").alias("achats"),
                      F.min(F.when(F.col("r_rafale") == 1, F.col("rang"))).alias("premiere_alerte")))
    d = par_carte.agg(F.count("*").alias("rafales"), F.avg("achats").alias("achats_moy"),
                      F.avg(F.col("premiere_alerte") - 1).alias("passes_avant_alerte"),
                      F.sum(F.col("premiere_alerte").isNull().cast("int")).alias("jamais_vues")).first()
    print(f"\nrafales frauduleuses : {d['rafales']} cartes, {d['achats_moy']:.1f} achats en moyenne ; "
          f"en temps réel, {d['passes_avant_alerte']:.1f} achats passent avant la 1re alerte "
          f"(seuil {SEUIL_RAFALE}) ; {d['jamais_vues']} rafales jamais signalées")
    spark.stop()


if __name__ == "__main__":
    main()
