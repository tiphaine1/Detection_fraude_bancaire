# Variables communes. Usage (racine du dépôt) : source src/env.sh
export LAB_BUCKET_NAME="${LAB_BUCKET_NAME:-${KUBERNETES_NAMESPACE:?variable manquante}}"
export S3_PREFIX="${S3_PREFIX:-fraude}"
export S3="s3://$LAB_BUCKET_NAME/$S3_PREFIX"
export S3A="s3a://$LAB_BUCKET_NAME/$S3_PREFIX"
