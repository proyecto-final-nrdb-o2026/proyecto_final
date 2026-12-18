FROM spark:4.1.4-scala2.13-java17-python3-ubuntu

RUN mkdir -p /opt/spark/work-dir/.ivy

COPY docker/spark/ivysettings.xml /opt/firms/ivysettings.xml
COPY docker/spark/submit.sh /opt/firms/submit.sh
COPY etl/firms_common.py etl/spark_job.py etl/gold_job.py etl/analytics_job.py /opt/firms/
COPY etl/queries/ /opt/firms/queries/

ENTRYPOINT ["/bin/bash", "/opt/firms/submit.sh"]
