# Variables communes aux scripts. Usage (racine du dépôt) : source src/env.sh
export LAB_BUCKET_NAME="${LAB_BUCKET_NAME:-${KUBERNETES_NAMESPACE:?variable manquante}}"
export S3_ENDPOINT_URL="${S3_ENDPOINT_URL:-https://${AWS_S3_ENDPOINT:?variable manquante}}"
export S3="s3://$LAB_BUCKET_NAME"
export S3A="s3a://$LAB_BUCKET_NAME"
