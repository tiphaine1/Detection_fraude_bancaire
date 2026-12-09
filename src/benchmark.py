"""Mesure : les quatre règles sur les mêmes données avec pandas, DuckDB et Spark.

Usage : BASE=data python src/benchmark.py 1 1 10 100
Les facteurs répètent le jeu en mémoire (cartes et transactions renumérotées) : rien n'est
écrit. DuckDB et Spark sont limités à 2 threads, comme le CPU du service.
"""
import gc
import os
import sys
import time

import duckdb
import numpy as np
import pandas as pd

BASE = os.environ.get("BASE", "data")
CSV = f"{BASE}/bronze/transactions.csv"
facteurs = [int(x) for x in sys.argv[1:]] or [1, 10]


def avec_pandas(k):
    df = pd.read_csv(CSV).drop_duplicates().dropna(subset=["amount"])
    df = df.drop(columns=["merchant_cat"])
    df["country"] = df["country"].str.upper()
    df["ts"] = pd.to_datetime(df["ts"])
    df = pd.concat([df.assign(card_id=df.card_id + i * 10_000, tx_id=df.tx_id + i * 100_000)
                    for i in range(k)])
    df["sec"] = (df["ts"] - pd.Timestamp("1970-01-01")).dt.total_seconds().astype("int64")
    df = df.sort_values(["card_id", "sec", "tx_id"]).reset_index(drop=True)
    cle = df["card_id"].to_numpy() * 10**10 + df["sec"].to_numpy()

    def voisins(cles, demi):
        return (np.searchsorted(cles, cles + demi, side="right")
                - np.searchsorted(cles, cles - demi, side="left"))

    nb = voisins(cle, 600)
    groupe = df.groupby("card_id")
    prev = groupe["country"].shift()
    voyage = ((df["country"] != prev) & prev.notna() & (groupe["sec"].diff() < 1800)
              & (df["channel"] == "en_ligne"))
    mediane = groupe["amount"].transform("quantile", 0.5, interpolation="lower")
    rond = ((df["channel"] == "en_ligne") & (df["amount"] >= 100)
            & (df["amount"] % 50 == 0)).to_numpy()
    nb_ronds = voisins(cle[rond], 86400)
    return (int((nb >= 5).sum()), int(voyage.sum()), int((df["amount"] / mediane >= 8).sum()),
            int((nb_ronds >= 3).sum()))


def avec_duckdb(k):
    con = duckdb.connect()
    con.sql("SET threads = 2")
    con.sql(f"""CREATE TABLE silver AS
        SELECT DISTINCT tx_id + i * 100000 AS tx_id, card_id + i * 10000 AS card_id, ts,
               upper(country) AS country, amount, channel
        FROM read_csv('{CSV}'), range({k}) AS t(i) WHERE amount IS NOT NULL""")
    return con.sql("""
        WITH v AS (
            SELECT *, channel = 'en_ligne' AND amount >= 100 AND amount % 50 = 0 AS rond
            FROM silver),
        f AS (
            SELECT channel, country, amount, rond,
              count(*) OVER (PARTITION BY card_id ORDER BY epoch(ts)
                RANGE BETWEEN 600 PRECEDING AND 600 FOLLOWING) AS nb,
              sum(rond::int) OVER (PARTITION BY card_id ORDER BY epoch(ts)
                RANGE BETWEEN 86400 PRECEDING AND 86400 FOLLOWING) AS nb_ronds,
              lag(country) OVER w AS prev_country,
              epoch(ts) - lag(epoch(ts)) OVER w AS sec,
              quantile_disc(amount, 0.5) OVER (PARTITION BY card_id) AS mediane
            FROM v WINDOW w AS (PARTITION BY card_id ORDER BY ts, tx_id))
        SELECT count(*) FILTER (WHERE nb >= 5),
          count(*) FILTER (WHERE country <> prev_country AND sec < 1800
                           AND channel = 'en_ligne'),
          count(*) FILTER (WHERE amount / mediane >= 8),
          count(*) FILTER (WHERE rond AND nb_ronds >= 3)
        FROM f""").fetchall()[0]


def avec_spark(spark, k):
    from pyspark.sql import functions as F

    from regles import ajoute_regles

    raw = spark.read.csv(CSV, header=True).dropDuplicates()
    silver = (raw.withColumn("tx_id", F.col("tx_id").cast("int"))
              .withColumn("card_id", F.col("card_id").cast("int"))
              .withColumn("ts", F.to_timestamp("ts"))
              .withColumn("amount", F.col("amount").cast("double"))
              .withColumn("country", F.upper("country"))
              .filter(F.col("amount").isNotNull())
              .drop("merchant_cat"))
    silver = (silver.crossJoin(spark.range(k).withColumnRenamed("id", "i"))
              .withColumn("tx_id", F.col("tx_id") + F.col("i") * 100000)
              .withColumn("card_id", F.col("card_id") + F.col("i") * 10000).drop("i"))
    r = ajoute_regles(silver).agg(F.sum("r_rafale"), F.sum("r_voyage"),
                                  F.sum("r_montant"), F.sum("r_rond")).first()
    return tuple(int(x) for x in r)


def mesure(nom, fonction, k):
    debut = time.time()
    res = tuple(int(x) for x in fonction(k))
    print(f"{nom:7s} {k:7d} {lignes_x1 * k:10d} {time.time() - debut:9.1f}  {res}", flush=True)
    gc.collect()


lignes_x1 = duckdb.sql(f"""SELECT count(*) FROM (SELECT DISTINCT * FROM read_csv('{CSV}'))
                           WHERE amount IS NOT NULL""").fetchall()[0][0]
print(f"{'moteur':7s} {'facteur':>7s} {'lignes':>10s} {'secondes':>9s}  "
      "alertes (rafale, voyage, montant, rond)", flush=True)
for k in facteurs:
    mesure("pandas", avec_pandas, k)
    mesure("duckdb", avec_duckdb, k)

from spark_session import get_spark  # la JVM n'est démarrée qu'après pandas et DuckDB

spark = get_spark("benchmark")
for k in facteurs:
    mesure("spark", lambda f: avec_spark(spark, f), k)
spark.stop()
