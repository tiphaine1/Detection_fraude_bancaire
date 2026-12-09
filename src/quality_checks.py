"""Contrôles qualité automatiques : le pipeline s'arrête avant d'écrire si l'un d'eux échoue."""
import os

from pyspark.sql import functions as F

MIN_SILVER = int(os.environ.get("MIN_SILVER", "35000"))
MAX_REJETS_PCT = float(os.environ.get("MAX_REJETS_PCT", "1.0"))


def controle(silver, n_silver, n_rejets):
    """Affiche les contrôles et renvoie True seulement s'ils passent tous."""
    vides = " OR ".join(f"{c} IS NULL" for c in silver.columns)
    pct = 100 * n_rejets / (n_silver + n_rejets)
    n_uniques = silver.select("tx_id").distinct().count()
    n_vides = silver.filter(vides).count()
    n_negatifs = silver.filter("amount <= 0").count()
    n_pays = silver.filter(~F.col("country").rlike("^[A-Z]{2}$")).count()
    resultats = [
        ("assez de lignes silver", n_silver >= MIN_SILVER, f"{n_silver} (min {MIN_SILVER})"),
        ("part en quarantaine", pct <= MAX_REJETS_PCT, f"{pct:.2f} % (max {MAX_REJETS_PCT} %)"),
        ("tx_id uniques", n_uniques == n_silver, f"{n_uniques} distincts"),
        ("aucune valeur manquante", n_vides == 0, f"{n_vides} ligne(s)"),
        ("montants strictement positifs", n_negatifs == 0, f"{n_negatifs} ligne(s)"),
        ("pays sur 2 majuscules", n_pays == 0, f"{n_pays} ligne(s)"),
    ]
    print("=== CONTRÔLES QUALITÉ AUTOMATIQUES ===")
    for nom, ok, detail in resultats:
        print(f"{'OK   ' if ok else 'ÉCHEC'} {nom:32s} {detail}")
    return all(ok for _, ok, _ in resultats)
