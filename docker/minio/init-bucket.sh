#!/bin/sh
set -eu

attempt=0
until mc alias set local "$MINIO_ENDPOINT" "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1; do
    attempt=$((attempt + 1))
    if [ "$attempt" -ge 60 ]; then
        echo "No se pudo conectar a MinIO" >&2
        exit 1
    fi
    sleep 2
done

mc mb --ignore-existing "local/$ANALYTICS_BUCKET"
cat <<EOF >/tmp/firms-spark-policy.json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetBucketLocation", "s3:ListBucket", "s3:ListBucketMultipartUploads"],
      "Resource": ["arn:aws:s3:::$ANALYTICS_BUCKET"]
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"],
      "Resource": ["arn:aws:s3:::$ANALYTICS_BUCKET/*"]
    }
  ]
}
EOF
mc admin policy create local firms-spark /tmp/firms-spark-policy.json
mc admin user add local firms-spark "$MINIO_SPARK_PASSWORD"
mc admin policy attach local firms-spark --user firms-spark
