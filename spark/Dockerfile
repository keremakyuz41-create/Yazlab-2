FROM apache/spark:3.5.1-scala2.12-java17-python3-ubuntu
USER root
# Kafka kaynağı/hedefi için Spark bağlayıcıları (çalışma anında internet gerektirmesin)
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar /opt/spark/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar /opt/spark/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar /opt/spark/jars/
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/
RUN pip3 install --no-cache-dir PyYAML==6.0.2
COPY common /app/common
COPY spark /app/spark
RUN mkdir -p /tmp/checkpoints && chown -R 185:185 /tmp/checkpoints /app
USER 185
ENV PYTHONPATH=/app PYSPARK_PYTHON=python3
CMD ["/opt/spark/bin/spark-submit", "--master", "local[*]", "--driver-memory", "1g", "/app/spark/streaming_job.py"]
