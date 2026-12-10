"""Vérification indépendante avec DuckDB, sans Spark, directement sur le CSV brut.

1. Nettoyage refait en SQL : doit redonner le même nombre de lignes silver.
2. Règle « rafale » recalculée par auto-jointure (et non par fenêtre) : doit redonner
   le même nombre d'alertes que fraud_pipeline.py.

Lancement (depuis src/) :
  aws s3 --profile default sync "s3://$LAB_BUCKET_NAME/bronze/" ../data/bronze/
  BASE=../data python verify_fraud.py
"""
import os

import duckdb

BASE = os.environ.get("BASE", "data")
SEUIL_RAFALE = int(os.environ.get("SEUIL_RAFALE", "5"))
con = duckdb.connect()

con.execute(f"""
CREATE TABLE t AS
SELECT DISTINCT tx_id, card_id, CAST(ts AS TIMESTAMP) AS ts, merchant_cat,
       upper(country) AS country, CAST(amount AS DOUBLE) AS amount, channel
FROM (SELECT DISTINCT * FROM read_csv('{BASE}/bronze/transactions.csv', all_varchar = true))
WHERE nullif(trim(amount), '') IS NOT NULL
""")
print("lignes silver (DuckDB) :", con.execute("SELECT count(*) FROM t").fetchone()[0])

con.execute(f"""
CREATE TABLE alertes AS
SELECT a.tx_id
FROM t a JOIN t b
  ON a.card_id = b.card_id
 AND b.ts BETWEEN a.ts - INTERVAL 600 SECOND AND a.ts + INTERVAL 600 SECOND
GROUP BY a.tx_id
HAVING count(*) >= {SEUIL_RAFALE}
""")
n = con.execute("SELECT count(*) FROM alertes").fetchone()[0]
vp = con.execute(f"""
SELECT count(*) FROM alertes a
JOIN read_csv('{BASE}/bronze/labels.csv', all_varchar = true) l USING (tx_id)
""").fetchone()[0]
print(f"alertes rafale (DuckDB, seuil {SEUIL_RAFALE}) :", n)
print("dont vraies fraudes :", vp)
