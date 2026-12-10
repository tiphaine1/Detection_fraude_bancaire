
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    to_timestamp,
    upper,
)


# Configuration S3
bucket = os.environ["LAB_BUCKET_NAME"]
endpoint = os.environ["S3_ENDPOINT_URL"]
access_key = os.environ["AWS_ACCESS_KEY_ID"]
secret_key = os.environ["AWS_SECRET_ACCESS_KEY"]
session_token = os.environ.get("AWS_SESSION_TOKEN")

bronze_path = f"s3a://{bucket}/bronze/transactions.csv"
silver_path = f"s3a://{bucket}/silver/transactions"


# Création de la session Spark
builder = (
    SparkSession.builder
    .appName("FraudDetection-BronzeToSilver")
    .master("local[*]")
    .config("spark.hadoop.fs.s3a.endpoint", endpoint)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "true")
    .config("spark.hadoop.fs.s3a.access.key", access_key)
    .config("spark.hadoop.fs.s3a.secret.key", secret_key)
)

if session_token:
    builder = builder.config(
        "spark.hadoop.fs.s3a.session.token",
        session_token
    )
    builder = builder.config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider"
    )
else:
    builder = builder.config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    )

spark = builder.getOrCreate()
spark.sparkContext.setLogLevel("WARN")


# Lecture des données Bronze
print("\nLecture Bronze")

df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "false")
    .csv(bronze_path)
)

bronze_count = df.count()

print("Le nombre de lignes Bronze est", bronze_count)
df.printSchema()


# Suppression des doublons
print("\nSuppression des doublons")

df = df.dropDuplicates()

deduplicated_count = df.count()

print("Après suppression des doublons :", deduplicated_count)
print("Nombre de doublons supprimés :", bronze_count - deduplicated_count)


# Nettoyage des colonnes
print("\nTransformation des colonnes")

df = (
    df
    .withColumn("ts", to_timestamp(col("ts")))
    .withColumn("amount", col("amount").cast("double"))
    .withColumn("country", upper(col("country")))
)


# Suppression des montants manquants
print("\nSuppression des montants manquants")

before_filter_count = df.count()

df = df.filter(col("amount").isNotNull())

silver_count = df.count()

print("Avant suppression :", before_filter_count)
print("Après la suppression des montants manquants :", silver_count)
print("Montants manquants supprimés :", before_filter_count - silver_count)


# Vérification finale
print("\nDonnées Silver")

df.printSchema()
df.show(10, truncate=False)


# Sauvegarde en Parquet dans S3 Silver
print("\nSauvegarde Silver")

df.write.mode("overwrite").parquet(silver_path)

print("Les données sont enregistrées dans :", silver_path)

spark.stop()

print("\nFin du nettoyage")
