"""Les quatre règles de détection de fraude, écrites avec des fonctions de fenêtre Spark.

rafale  : au moins seuil_rafale transactions de la carte à +/- 10 minutes
voyage  : pays différent de la transaction précédente, peu après, achat en ligne
montant : montant >= seuil_montant fois la médiane de la carte
rond    : achat en ligne d'au moins 100 EUR, multiple de 50, répété à +/- 24 h
score   : nombre de règles déclenchées (0 à 4)
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

# (seuil rafale, seuil montant, fenêtre voyage en secondes, seuil rond)
REGLAGES = {"initial": (5, 8, 3600, 2), "final": (5, 8, 1800, 3)}
COLONNES = ["r_rafale", "r_voyage", "r_montant", "r_rond"]


def ajoute_regles(silver, seuil_rafale=5, seuil_montant=8, fenetre_voyage=1800,
                  seuil_rond=3, corrige_null=True, passe_seulement=False):
    ts = F.col("ts").cast("long")
    w_ordre = Window.partitionBy("card_id").orderBy(ts, "tx_id")  # ordre déterministe
    fin_10min = 0 if passe_seulement else 600
    fin_24h = 0 if passe_seulement else 86400
    w_10min = Window.partitionBy("card_id").orderBy(ts).rangeBetween(-600, fin_10min)
    w_24h = Window.partitionBy("card_id").orderBy(ts).rangeBetween(-86400, fin_24h)
    w_carte = Window.partitionBy("card_id")
    rond = ((F.col("channel") == "en_ligne") & (F.col("amount") >= 100)
            & (F.col("amount") % 50 == 0))

    feat = (silver
            .withColumn("nb_10min", F.count("*").over(w_10min))
            .withColumn("prev_country", F.lag("country").over(w_ordre))
            .withColumn("sec_depuis_prec", ts - F.lag(ts).over(w_ordre))
            .withColumn("mediane_carte", F.percentile_approx("amount", 0.5).over(w_carte))
            .withColumn("ratio_montant", F.col("amount") / F.col("mediane_carte"))
            .withColumn("est_rond", rond.cast("int"))
            .withColumn("nb_ronds_24h", F.sum("est_rond").over(w_24h)))

    feat = (feat
            .withColumn("r_rafale", (F.col("nb_10min") >= seuil_rafale).cast("int"))
            .withColumn("r_voyage", ((F.col("country") != F.col("prev_country"))
                                     & (F.col("sec_depuis_prec") < fenetre_voyage)
                                     & (F.col("channel") == "en_ligne")).cast("int"))
            .withColumn("r_montant", (F.col("ratio_montant") >= seuil_montant).cast("int"))
            .withColumn("r_rond", ((F.col("est_rond") == 1)
                                   & (F.col("nb_ronds_24h") >= seuil_rond)).cast("int")))

    # 1re transaction d'une carte : pas de précédente, donc r_voyage = NULL.
    # Sans fillna, score = 1 + NULL = NULL et la fraude disparaît sans erreur.
    if corrige_null:
        feat = feat.fillna(0, COLONNES)
    return feat.withColumn("score", sum(F.col(c) for c in COLONNES))
