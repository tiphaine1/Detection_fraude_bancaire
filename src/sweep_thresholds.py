"""Balayage des seuils : précision, rappel, f1 et coût métier de chaque réglage.

precision : part des alertes de la règle qui sont de vraies fraudes
rappel    : part des fraudes du type visé que la règle retrouve
cout_A/B  : coût du score >= 1 complet (seul ce seuil change, les autres au réglage final),
            sur les cartes paires (A, pour choisir) et impaires (B, pour contrôler)
"""
import os

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

from regles import REGLAGES

BASE = os.environ.get("BASE", "data")
COUT_FP, COUT_FN = 5, 100
df = duckdb.sql(f"SELECT * FROM read_parquet('{BASE}/gold/scored_transactions/*.parquet')").df()
vrai = df["vraie_fraude"] == 1
groupe_a = df["card_id"] % 2 == 0
voyage_base = ((df["country"] != df["prev_country"]) & df["prev_country"].notna()
               & (df["channel"] == "en_ligne"))
rond_base = df["est_rond"] == 1

alertes = {  # règle -> (type visé, fonction du seuil, seuils essayés)
    "rafale": ("rafale", lambda s: df["nb_10min"] >= s, [2, 3, 4, 5, 6, 7]),
    "montant": ("montant_anormal", lambda s: df["ratio_montant"] >= s, [4, 6, 8, 10, 12, 15]),
    "voyage": ("voyage_impossible", lambda s: voyage_base & (df["sec_depuis_prec"] < s),
               [900, 1800, 3600, 7200, 14400]),
    "rond": ("montant_rond_repete", lambda s: rond_base & (df["nb_ronds_24h"] >= s),
             [1, 2, 3, 4]),
}
seuil_final = dict(zip(["rafale", "montant", "voyage", "rond"], REGLAGES["final"]))


def f1_de(alerte, cible, masque):
    n = int((alerte & masque).sum())
    p = int((alerte & vrai & masque).sum()) / n if n else 0.0
    r = int((alerte & cible & masque).sum()) / int((cible & masque).sum())
    return n, p, r, 2 * p * r / (p + r) if p + r else 0.0


def cout(alerte, masque):
    fp = int((alerte & ~vrai & masque).sum())
    fn = int((~alerte & vrai & masque).sum())
    return COUT_FP * fp + COUT_FN * fn


lignes = []
for nom, (type_vise, regle, seuils) in alertes.items():
    cible = df["fraud_type"] == type_vise
    autres = pd.Series(False, index=df.index)
    for autre, (_, regle_autre, _) in alertes.items():
        if autre != nom:
            autres |= regle_autre(seuil_final[autre])
    for s in seuils:
        a = regle(s)
        n, p, r, f = f1_de(a, cible, pd.Series(True, index=df.index))
        lignes.append((nom, s, n, round(p, 3), round(r, 3), round(f, 3),
                       cout(a | autres, groupe_a), cout(a | autres, ~groupe_a)))

res = pd.DataFrame(lignes, columns=["regle", "seuil", "alertes", "precision",
                                    "rappel", "f1", "cout_A", "cout_B"])
pd.set_option("display.width", 200)
print(res.to_string(index=False))
res.to_csv("evidence/resultats_seuils.csv", index=False)

fig, axes = plt.subplots(2, 4, figsize=(13, 5.2))
for j, (nom, g) in enumerate(res.groupby("regle", sort=False)):
    x = range(len(g))
    axes[0][j].plot(x, g["precision"], "o-", label="précision")
    axes[0][j].plot(x, g["rappel"], "s-", label="rappel du type visé")
    axes[0][j].set_ylim(-0.03, 1.05)
    axes[0][j].set_title(f"règle {nom}", fontsize=10)
    axes[1][j].plot(x, g["cout_A"], "o-", color="tab:red", label="coût cartes paires (A)")
    axes[1][j].plot(x, g["cout_B"], "s--", color="tab:purple", label="coût cartes impaires (B)")
    axes[1][j].set_yscale("log")
    for ax in (axes[0][j], axes[1][j]):
        ax.set_xticks(list(x), [str(v) for v in g["seuil"]], fontsize=8)
        ax.grid(alpha=0.3)
        ax.axvline(list(g["seuil"]).index(seuil_final[nom]), color="grey", ls=":")
axes[0][0].legend(fontsize=8)
axes[1][0].legend(fontsize=8)
axes[1][0].set_ylabel("coût en EUR (log)")
fig.tight_layout()
fig.savefig("evidence/fig_seuils.png", dpi=130)
print("écrit : evidence/resultats_seuils.csv et evidence/fig_seuils.png")
