"""Vérification indépendante complète avec DuckDB : les 3 règles, les 2 réglages.

Tout est recalculé depuis les CSV bruts, sans Spark, puis comparé aux métriques Spark.
verify_fraud.py contrôle la règle rafale ; ce script étend le contrôle à tout le reste.
Autre moteur, auto-jointure pour la rafale, médiane quantile_disc au lieu de percentile_approx.
Usage (après copie locale de bronze et gold) : BASE=data python src/verify_complet.py
"""
import os
import sys

import duckdb

from regles import REGLAGES  # seuls les seuils sont partagés avec Spark

BASE = os.environ.get("BASE", "data")
con = duckdb.connect()
con.sql(f"CREATE TABLE labels AS SELECT * FROM read_csv('{BASE}/bronze/labels.csv')")
con.sql(f"""CREATE TABLE silver AS
    SELECT DISTINCT tx_id, card_id, ts, merchant_cat, upper(country) AS country, amount, channel
    FROM read_csv('{BASE}/bronze/transactions.csv') WHERE amount IS NOT NULL""")

con.sql("""CREATE TABLE variables AS
WITH rafale AS (
    SELECT a.tx_id, count(*) AS nb_10min
    FROM silver a JOIN silver b ON a.card_id = b.card_id
     AND b.ts BETWEEN a.ts - INTERVAL 600 SECOND AND a.ts + INTERVAL 600 SECOND
    GROUP BY a.tx_id),
suivi AS (
    SELECT tx_id, lag(country) OVER w AS prev_country,
           epoch(ts) - lag(epoch(ts)) OVER w AS sec_depuis_prec,
           quantile_disc(amount, 0.5) OVER (PARTITION BY card_id) AS mediane
    FROM silver WINDOW w AS (PARTITION BY card_id ORDER BY ts, tx_id))
SELECT s.tx_id, s.country, s.channel, r.nb_10min, u.prev_country, u.sec_depuis_prec,
       round(s.amount / u.mediane, 2) AS ratio_montant, l.tx_id IS NOT NULL AS vraie_fraude
FROM silver s JOIN rafale r USING (tx_id) JOIN suivi u USING (tx_id)
LEFT JOIN labels l USING (tx_id)""")

con.sql("CREATE TABLE duck (reglage VARCHAR, regle VARCHAR, alertes BIGINT, vp BIGINT)")
for nom, (seuil_rafale, seuil_montant, delai_voyage) in REGLAGES.items():
    con.sql(f"""INSERT INTO duck
    WITH t AS (
        SELECT *, nb_10min >= {seuil_rafale} AS r_rafale,
            coalesce(country <> prev_country AND sec_depuis_prec < {delai_voyage}
                     AND channel = 'en_ligne', false) AS r_voyage,
            ratio_montant >= {seuil_montant} AS r_montant
        FROM variables),
    s AS (SELECT *, r_rafale::int + r_voyage::int + r_montant::int AS score FROM t),
    alertes AS (
        SELECT 'rafale' AS regle, * FROM s WHERE r_rafale
        UNION ALL SELECT 'voyage', * FROM s WHERE r_voyage
        UNION ALL SELECT 'montant', * FROM s WHERE r_montant
        UNION ALL SELECT 'score >= 1', * FROM s WHERE score >= 1
        UNION ALL SELECT 'score >= 2', * FROM s WHERE score >= 2)
    SELECT '{nom}', regle, count(*), count(*) FILTER (WHERE vraie_fraude)
    FROM alertes GROUP BY regle""")

con.sql(f"CREATE TABLE spark AS SELECT * FROM read_csv('{BASE}/gold/metrics_reglages/*.csv')")
con.sql(f"""CREATE TABLE pipeline AS
    SELECT 'initial' AS reglage, regle, alertes, vrais_positifs AS VP
    FROM read_parquet('{BASE}/gold/fraud_metrics/*.parquet')""")
con.sql("""CREATE TABLE comparaison AS
    SELECT s.source, d.reglage, d.regle, d.alertes AS alertes_duckdb, s.alertes AS alertes_spark,
           d.vp AS vp_duckdb, s.VP AS vp_spark,
           CASE WHEN d.alertes = s.alertes AND d.vp = s.VP
                THEN 'IDENTIQUE' ELSE 'ECART' END AS verdict
    FROM duck d JOIN (
        SELECT 'evaluation' AS source, reglage, regle, alertes, VP FROM spark
        UNION ALL SELECT 'fraud_pipeline', reglage, regle, alertes, VP FROM pipeline
    ) s USING (reglage, regle)""")
print("lignes silver (DuckDB) :", con.sql("SELECT count(*) FROM silver").fetchall()[0][0])
print("=== DUCKDB CONTRE SPARK ===")
con.sql("SELECT * FROM comparaison ORDER BY source, reglage DESC, regle").show(max_rows=20)
ok, total = con.sql("""SELECT count(*) FILTER (WHERE verdict = 'IDENTIQUE'), count(*)
                       FROM comparaison""").fetchall()[0]
print(f"{ok} comparaisons sur {total} identiques")
sys.exit(0 if ok == total == 15 else 1)
