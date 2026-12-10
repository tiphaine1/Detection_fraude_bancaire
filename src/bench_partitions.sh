#!/usr/bin/env bash
# Mesure l'effet de spark.sql.shuffle.partitions (200 = défaut Spark, 8 = notre réglage)
# sur fraud_pipeline.py. 3 répétitions par valeur, résultats dans bench_partitions.txt.
# Lancement (depuis src/) : BASE=s3a://$LAB_BUCKET_NAME bash bench_partitions.sh
set -e
export LC_NUMERIC=C
OUT=bench_partitions.txt
echo "namespace=${KUBERNETES_NAMESPACE:-local}  date=$(date '+%F %T')  BASE=${BASE:-data}" | tee "$OUT"
for parts in 200 8; do
  for i in 1 2 3; do
    debut=$(date +%s%N)
    PARTS=$parts python fraud_pipeline.py > /dev/null
    fin=$(date +%s%N)
    printf "PARTS=%-4s essai %s : %6.1f s\n" "$parts" "$i" "$(awk -v a="$debut" -v b="$fin" 'BEGIN{print (b-a)/1e9}')" | tee -a "$OUT"
  done
done
