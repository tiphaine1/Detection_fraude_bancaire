#!/usr/bin/env bash
# Effet de spark.sql.shuffle.partitions (200 = défaut Spark, 8 = notre réglage), 3 essais.
# Usage (racine du dépôt) : BASE=$S3A bash src/bench_partitions.sh
set -u
OUT=evidence/resultats_partitions.txt
echo "namespace=${KUBERNETES_NAMESPACE:-local}  date=$(date '+%F %T')" | tee "$OUT"
for parts in 200 8; do
  for essai in 1 2 3; do
    ligne=$(PARTS=$parts python src/fraud_pipeline.py 2>/dev/null | grep "durée totale")
    echo "essai $essai : ${ligne:-ECHEC avec PARTS=$parts}" | tee -a "$OUT"
  done
done
