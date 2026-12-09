#!/usr/bin/env bash
# Tout le traitement, à lancer depuis la racine du dépôt après src/ingest.sh
set -euo pipefail
source src/env.sh

echo "== 1. Pipeline Spark (bronze -> silver -> gold)"
BASE="$S3A" python src/fraud_pipeline.py
echo "== 2. Copie locale de bronze et gold pour DuckDB"
mkdir -p data/bronze data/gold evidence
aws s3 sync "$S3/bronze/" data/bronze/ --exclude "*" --include "transactions.csv" \
  --include "labels.csv" --only-show-errors
aws s3 sync "$S3/gold/" data/gold/ --delete --exclude "iceberg/*" --only-show-errors
echo "== 3. Vérification indépendante (DuckDB)"
BASE=data python src/verify_fraud.py
echo "== 4. Balayage des seuils et coût métier"
BASE=data python src/sweep_thresholds.py
echo "== 5. Mesures pandas, DuckDB, Spark"
BASE=data python src/benchmark.py 1 1 10 100 | tee evidence/resultats_benchmark.txt
echo "== 6. Règles contre modèle MLlib"
BASE="$S3A" python src/mllib_baseline.py
echo "== 7. Silver partitionné par jour"
BASE="$S3A" python src/partition_date.py
echo "== 8. Table Iceberg"
BASE="$S3A" python src/iceberg_gold.py
echo "== 9. Contenu du bucket"
for zone in bronze silver quarantine gold; do
  aws s3 ls "$S3/$zone/" --recursive --summarize --human-readable | tail -2 | sed "s/^/$zone : /"
done
