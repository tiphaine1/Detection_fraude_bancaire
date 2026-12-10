#!/usr/bin/env bash
# Extra : déploie le CronJob, le déclenche une fois pour la preuve, puis le suspend
# (les identifiants S3 d'Onyxia sont temporaires). À lancer après src/ingest.sh.
set -euo pipefail

kubectl create configmap pipeline-code \
  --from-file=src/clean_silver.py --from-file=src/fraud_pipeline.py \
  --from-file=src/spark_session.py --from-file=src/quality_checks.py \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f k8s/cronjob-pipeline.yaml
kubectl delete job fraud-nightly-test --ignore-not-found
kubectl create job fraud-nightly-test --from=cronjob/fraud-nightly
kubectl wait --for=condition=complete job/fraud-nightly-test --timeout=600s
kubectl patch cronjob fraud-nightly -p '{"spec":{"suspend":true}}'
kubectl get cronjob fraud-nightly
kubectl get job fraud-nightly-test
kubectl logs job/fraud-nightly-test -c pipeline | grep -E "silver|gold|score >=|OK|ÉCHEC"
