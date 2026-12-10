#!/usr/bin/env bash
# Ingestion : crée les ConfigMaps et le Secret attendus par k8s/job-ingest.yaml, puis lance le Job.
# Relançable. Usage (racine du dépôt) : bash src/ingest.sh
set -euo pipefail
source src/env.sh

kubectl create configmap generator-script --from-file=generate.py=src/generate_fraud.py \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl create configmap s3-config \
  --from-literal=LAB_BUCKET_NAME="$LAB_BUCKET_NAME" \
  --from-literal=AWS_ENDPOINT_URL="$S3_ENDPOINT_URL" \
  --from-literal=S3_ENDPOINT_URL="$S3_ENDPOINT_URL" \
  --from-literal=AWS_S3_ENDPOINT="$AWS_S3_ENDPOINT" \
  --from-literal=AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}" \
  --dry-run=client -o yaml | kubectl apply -f -

# Identifiants temporaires d'Onyxia -> Secret ; le fichier intermédiaire est aussitôt détruit
tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT
env | grep -E '^AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY|SESSION_TOKEN)=' > "$tmp"
kubectl create secret generic s3-credentials --from-env-file="$tmp" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl delete job ingest-bronze --ignore-not-found
kubectl apply -f k8s/job-ingest.yaml
kubectl wait --for=condition=complete job/ingest-bronze --timeout=300s
kubectl get job ingest-bronze
kubectl get pods -l job-name=ingest-bronze
kubectl logs job/ingest-bronze -c generate
kubectl logs job/ingest-bronze -c upload
