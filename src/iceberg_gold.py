"""Extra : les alertes en table Apache Iceberg, avec voyage dans le temps.

Snapshot 1 = alertes du réglage initial, snapshot 2 = alertes du réglage final.
Usage (après clean_silver.py) : BASE=$S3A python src/iceberg_gold.py
"""
import os

from pyspark.sql import functions as F

from regles import REGLAGES, ajoute_regles, lire_labels, lire_silver
from spark_session import get_spark

BASE = os.environ.get("BASE", "data")
PAQUET = os.environ.get("ICEBERG_PACKAGE",
                        "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0")
TABLE = "lake.fraude.alertes"

# Configuration Iceberg passée au lancement de la JVM : spark_session.py n'est pas modifié
CONF = {
    "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.catalog.lake": "org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.lake.type": "hadoop",
    "spark.sql.catalog.lake.warehouse": f"{BASE}/gold/iceberg"}
os.environ["PYSPARK_SUBMIT_ARGS"] = " ".join(
    [f"--packages {PAQUET}"] + [f"--conf {c}={v}" for c, v in CONF.items()] + ["pyspark-shell"])
spark = get_spark("iceberg-gold")

silver = lire_silver(spark, BASE)
labels = lire_labels(spark, BASE).select("tx_id", "vraie_fraude")


def alertes(reglage):
    return (ajoute_regles(silver, *REGLAGES[reglage]).filter("score >= 1")
            .join(labels, "tx_id", "left").fillna(0, ["vraie_fraude"])
            .select("tx_id", "card_id", "ts", "amount", "score", "vraie_fraude")
            .withColumn("reglage", F.lit(reglage)))


def dernier_snapshot():
    return (spark.table(f"{TABLE}.history").orderBy(F.col("made_current_at").desc())
            .first()["snapshot_id"])


alertes("initial").writeTo(TABLE).using("iceberg").createOrReplace()
snapshot_initial = dernier_snapshot()
alertes("final").writeTo(TABLE).overwrite(F.lit(True))

print("=== HISTORIQUE DE LA TABLE ICEBERG ===")
spark.sql(f"SELECT committed_at, snapshot_id, operation FROM {TABLE}.snapshots "
          "ORDER BY committed_at DESC LIMIT 2").show(truncate=False)
requete = ("SELECT reglage, count(*) AS alertes, sum(vraie_fraude) AS vraies_fraudes, "
           "count(*) - sum(vraie_fraude) AS faux_positifs FROM {} GROUP BY reglage")
print("version courante :")
spark.sql(requete.format(TABLE)).show()
print(f"voyage dans le temps : VERSION AS OF {snapshot_initial}")
spark.sql(requete.format(f"{TABLE} VERSION AS OF {snapshot_initial}")).show()
spark.stop()
