#!/usr/bin/env bash
# Tout le traitement, à lancer depuis la racine du dépôt après src/ingest.sh
set -euo pipefail
source src/env.sh
mkdir -p data/bronze data/gold evidence

echo "== 1. Silver : nettoyage (clean_silver.py)"
python src/clean_silver.py
echo "== 2. Gold : 3 règles et évaluation (fraud_pipeline.py)"
(cd src && BASE="$S3A" python fraud_pipeline.py)
echo "== 3. Qualité : défauts, quarantaine, contrôles automatiques"
BASE="$S3A" python src/quality_checks.py
echo "== 4. Deux réglages et coût métier"
BASE="$S3A" python src/evaluation.py
echo "== 5. Copie locale de bronze et gold"
aws s3 cp "$S3/bronze/transactions.csv" data/bronze/ --only-show-errors
aws s3 cp "$S3/bronze/labels.csv" data/bronze/ --only-show-errors
aws s3 sync "$S3/gold/" data/gold/ --delete --exclude "iceberg/*" --only-show-errors
echo "== 6. Vérifications indépendantes (DuckDB)"
(cd src && BASE=../data python verify_fraud.py)
BASE=data python src/verify_complet.py
echo "== 7. Détection au moment du paiement (temps_reel.py)"
BASE="$S3A" python src/temps_reel.py
echo "== 8. Balayage des seuils"
BASE=data python src/sweep_thresholds.py
echo "== 9. pandas, DuckDB, Spark"
BASE=data python src/benchmark.py 1 1 10 100 | tee evidence/resultats_benchmark.txt
echo "== 10. Règles contre modèle MLlib"
BASE="$S3A" python src/mllib_baseline.py
echo "== 11. Silver partitionné par jour"
BASE="$S3A" python src/partition_date.py
echo "== 12. Table Iceberg"
BASE="$S3A" python src/iceberg_gold.py
echo "== 13. Expérience : 4e règle « montant rond »"
BASE="$S3A" python src/regle_montant_rond.py
echo "== 14. Contenu du bucket"
aws s3 ls "$S3/bronze/" | grep -E "transactions|labels"
for zone in silver quarantine gold; do
  aws s3 ls "$S3/$zone/" --recursive --summarize --human-readable | tail -2 | sed "s/^/$zone : /"
done
