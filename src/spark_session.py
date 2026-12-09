"""Session Spark du projet. Sur Onyxia : BASE=s3a://<namespace>/fraude ; en local : BASE=data."""
import os
import sys

from pyspark.sql import SparkSession

os.environ["PYSPARK_PYTHON"] = sys.executable  # même Python pour le pilote et les workers


def get_spark(app_name, extra=None):
    b = (SparkSession.builder.appName(app_name).master("local[*]")
         # 200 partitions de shuffle par défaut : beaucoup trop pour environ 2 Mo
         .config("spark.sql.shuffle.partitions", os.environ.get("PARTS", "8"))
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.driver.memory", os.environ.get("DRIVER_MEM", "1g")))
    for cle, valeur in (extra or {}).items():
        b = b.config(cle, valeur)
    if os.environ.get("BASE", "").startswith("s3a://"):
        endpoint = os.environ.get("AWS_S3_ENDPOINT") or os.environ["AWS_ENDPOINT_URL"]
        if not endpoint.startswith("http"):
            endpoint = f"https://{endpoint}"
        b = (b.config("spark.hadoop.fs.s3a.endpoint", endpoint)
             .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
             .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
             .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
             .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                     "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
             .config("spark.hadoop.fs.s3a.path.style.access", "true"))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
