#!/usr/bin/env bash
set -euo pipefail

# Uso: submit.sh [spark_job|gold_job|analytics_job] [argumentos del job]
job="spark_job"
case "${1:-}" in
    spark_job|gold_job|analytics_job) job="$1"; shift ;;
esac

driver_ip="$(hostname -i)"
exec /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --conf "spark.driver.host=$driver_ip" \
    --conf spark.cores.max=2 \
    --conf spark.sql.shuffle.partitions=32 \
    --conf spark.jars.ivy=/opt/spark/work-dir/.ivy \
    --conf spark.jars.ivySettings=/opt/firms/ivysettings.xml \
    --conf spark.redaction.regex='(?i)secret|password|token|access[.]?key|connection[.]uri' \
    --packages org.mongodb.spark:mongo-spark-connector_2.13:11.2.0,org.apache.hadoop:hadoop-aws:3.4.2 \
    --py-files /opt/firms/firms_common.py \
    "/opt/firms/${job}.py" "$@"
