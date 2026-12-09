"""Session Spark commune au projet.

Sur Onyxia : BASE=s3a://<namespace> -> configuration S3A (comme au TP Spark).
En local    : BASE=data (ou tout autre dossier) -> lecture/écriture sur disque.
PARTS règle spark.sql.shuffle.partitions (8 par défaut, 200 = valeur par défaut de Spark).
"""
import os

from pyspark.sql import SparkSession


def get_spark(app_name):
    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        # 200 partitions de shuffle par défaut : beaucoup trop pour ~2 Mo de données
        .config("spark.sql.shuffle.partitions", os.environ.get("PARTS", "8"))
        .config("spark.sql.session.timeZone", "UTC")
    )

    if os.environ.get("BASE", "").startswith("s3a://"):
        endpoint = os.environ.get("AWS_S3_ENDPOINT", "")
        if endpoint and not endpoint.startswith("http"):
            endpoint = f"https://{endpoint}"
        builder = (
            builder
            .config("spark.hadoop.fs.s3a.endpoint", endpoint)
            .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
            .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
            .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
            .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                    "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
