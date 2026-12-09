"""Vérification indépendante avec DuckDB : tout est recalculé depuis les CSV bruts, sans Spark,
puis comparé aux métriques écrites par Spark dans gold/metrics.

Autre moteur, autre algorithme (auto-jointures au lieu de fenêtres pour les comptages),
autre médiane (quantile_disc, exacte, au lieu de percentile_approx).
"""
import os

import duckdb

from regles import REGLAGES  # seuls les seuils sont partagés avec Spark

BASE = os.environ.get("BASE", "data")
con = duckdb.connect()
con.sql(f"CREATE TABLE raw AS SELECT * FROM read_csv('{BASE}/bronze/transactions.csv')")
con.sql(f"CREATE TABLE labels AS SELECT * FROM read_csv('{BASE}/bronze/labels.csv')")
con.sql("""CREATE TABLE silver AS
    SELECT DISTINCT tx_id, card_id, ts, merchant_cat, upper(country) AS country, amount, channel
    FROM raw WHERE amount IS NOT NULL""")

print("=== QUALITÉ (DuckDB) ===")
con.sql("""SELECT (SELECT count(*) FROM raw) AS brutes,
    (SELECT count(*) FROM raw) - (SELECT count(*) FROM (SELECT DISTINCT * FROM raw)) AS doublons,
    (SELECT count(*) FROM (SELECT DISTINCT * FROM raw) WHERE amount IS NULL) AS sans_montant,
    (SELECT count(*) FROM (SELECT DISTINCT * FROM raw)
      WHERE country <> upper(country)) AS minuscules,
    (SELECT count(*) FROM silver) AS silver""").show()

con.sql("""CREATE TABLE variables AS
WITH rafale AS (
    SELECT a.tx_id, count(*) AS nb_10min
    FROM silver a JOIN silver b ON a.card_id = b.card_id
     AND b.ts BETWEEN a.ts - INTERVAL 600 SECOND AND a.ts + INTERVAL 600 SECOND
    GROUP BY a.tx_id),
ronds AS (
    SELECT tx_id, card_id, ts FROM silver
    WHERE channel = 'en_ligne' AND amount >= 100 AND amount % 50 = 0),
ronds_24h AS (
    SELECT a.tx_id, count(*) AS nb_ronds_24h
    FROM ronds a JOIN ronds b ON a.card_id = b.card_id
     AND b.ts BETWEEN a.ts - INTERVAL 86400 SECOND AND a.ts + INTERVAL 86400 SECOND
    GROUP BY a.tx_id),
suivi AS (
    SELECT tx_id, lag(country) OVER w AS prev_country,
           epoch(ts) - lag(epoch(ts)) OVER w AS sec_depuis_prec,
           quantile_disc(amount, 0.5) OVER (PARTITION BY card_id) AS mediane
    FROM silver WINDOW w AS (PARTITION BY card_id ORDER BY ts, tx_id))
SELECT s.tx_id, s.country, s.channel, r.nb_10min, u.prev_country, u.sec_depuis_prec,
       s.amount / u.mediane AS ratio_montant, coalesce(o.nb_ronds_24h, 0) AS nb_ronds_24h,
       l.tx_id IS NOT NULL AS vraie_fraude
FROM silver s JOIN rafale r USING (tx_id) JOIN suivi u USING (tx_id)
LEFT JOIN ronds_24h o USING (tx_id) LEFT JOIN labels l USING (tx_id)""")

con.sql("CREATE TABLE duck (reglage VARCHAR, regle VARCHAR, alertes BIGINT, vp BIGINT)")
for nom, (seuil_rafale, seuil_montant, fenetre_voyage, seuil_rond) in REGLAGES.items():
    con.sql(f"""INSERT INTO duck
    WITH t AS (
        SELECT *, nb_10min >= {seuil_rafale} AS r_rafale,
            coalesce(country <> prev_country AND sec_depuis_prec < {fenetre_voyage}
                     AND channel = 'en_ligne', false) AS r_voyage,
            ratio_montant >= {seuil_montant} AS r_montant,
            nb_ronds_24h >= {seuil_rond} AS r_rond
        FROM variables),
    s AS (SELECT *, r_rafale::int + r_voyage::int + r_montant::int + r_rond::int AS score FROM t),
    alertes AS (
        SELECT 'rafale' AS regle, * FROM s WHERE r_rafale
        UNION ALL SELECT 'voyage', * FROM s WHERE r_voyage
        UNION ALL SELECT 'montant', * FROM s WHERE r_montant
        UNION ALL SELECT 'rond', * FROM s WHERE r_rond
        UNION ALL SELECT 'score >= 1', * FROM s WHERE score >= 1
        UNION ALL SELECT 'score >= 2', * FROM s WHERE score >= 2)
    SELECT '{nom}', regle, count(*), count(*) FILTER (WHERE vraie_fraude)
    FROM alertes GROUP BY regle""")

con.sql(f"CREATE TABLE spark AS SELECT * FROM read_csv('{BASE}/gold/metrics/*.csv')")
con.sql("""CREATE TABLE comparaison AS
    SELECT d.reglage, d.regle, d.alertes AS alertes_duckdb, s.alertes AS alertes_spark,
           d.vp AS vp_duckdb, s.VP AS vp_spark,
           CASE WHEN d.alertes = s.alertes AND d.vp = s.VP
                THEN 'IDENTIQUE' ELSE 'ECART' END AS verdict
    FROM duck d JOIN spark s USING (reglage, regle)""")
print("=== DUCKDB CONTRE SPARK ===")
con.sql("SELECT * FROM comparaison ORDER BY reglage DESC, regle").show(max_rows=20)
ok, total = con.sql("""SELECT count(*) FILTER (WHERE verdict = 'IDENTIQUE'), count(*)
                       FROM comparaison""").fetchall()[0]
print(f"{ok} comparaisons sur {total} identiques")
