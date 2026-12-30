FROM apache/spark:4.0.5-scala2.13-java17-python3-ubuntu
USER root
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.0_2.13/1.12.0/iceberg-spark-runtime-4.0_2.13-1.12.0.jar /opt/spark/jars/
RUN chmod 644 /opt/spark/jars/iceberg-spark-runtime-*.jar
COPY job.py /job.py
COPY seq2.py queries.py /
